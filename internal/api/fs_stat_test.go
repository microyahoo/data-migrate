package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	"github.com/microyahoo/dataflux/internal/store"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type statReply struct {
	status int
	body   string
}

const (
	statFile     = `{"item":{"Name":"x","IsDir":false}}`
	statDir      = `{"item":{"Name":"","IsDir":true}}`
	statNull     = `{"item":null}`
	statNotFound = `{"error":"directory not found","status":404}`
	statIsFile   = `{"error":"is a file not a directory","status":500}`
)

// newStatWorkerServer mimics rclone operations/stat, keyed by "fs|remote".
// Unlisted calls fail the test so an unexpected fallback is caught.
func newStatWorkerServer(t *testing.T, replies map[string]statReply, calls *[]string) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req listRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode stat request: %v", err)
		}
		key := req.FS + "|" + req.Remote
		mu.Lock()
		*calls = append(*calls, key)
		mu.Unlock()
		reply, ok := replies[key]
		if !ok {
			t.Errorf("unexpected operations/stat call %q", key)
			reply = statReply{http.StatusInternalServerError, `{"error":"unexpected"}`}
		}
		if reply.status == 0 {
			reply.status = http.StatusOK
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(reply.status)
		_, _ = w.Write([]byte(reply.body))
	}))
}

// statWorker is a workerOperations fake for the durable rclone route. The new
// /api/fs/stat path never calls it; the field is kept so the fixture still
// proves that no durable Stat/StatLocal method is invoked.
type statWorker struct {
	workerOperations // embedded rclone client: the old rclone operations/stat route

	localResult *agentv1.StatPathResult
	localErr    error

	mu          sync.Mutex
	localCalls  []string
	rcloneCalls int
}

func (w *statWorker) Stat(ctx context.Context, fs, remote string) (*rclonemodel.ListItem, error) {
	w.mu.Lock()
	w.rcloneCalls++
	w.mu.Unlock()
	return w.workerOperations.Stat(ctx, fs, remote)
}

func (w *statWorker) StatLocal(_ context.Context, path string) (*agentv1.StatPathResult, error) {
	w.mu.Lock()
	w.localCalls = append(w.localCalls, path)
	w.mu.Unlock()
	return w.localResult, w.localErr
}

// fakeAgentStatQueries drives the transient best-effort route. It records the
// Worker, local path, and rclone spec the API asked for so tests can prove the
// direct path was used without any durable command.
type fakeAgentStatQueries struct {
	mu          sync.Mutex
	results     []*agentv1.StatQueryResult
	err         error
	local       *agentv1.StatPathResult
	localErr    error
	localPaths  []string
	fsCalls     []string
	remoteCalls []string
	calls       []string
	replies     map[string]statReply
	workerIDs   []string
	hadDeadline bool
}

func (f *fakeAgentStatQueries) QueryStat(ctx context.Context, workerID string, query *agentv1.StatQuery) (*agentv1.StatQueryResult, error) {
	_, hadDeadline := ctx.Deadline()
	f.mu.Lock()
	f.workerIDs = append(f.workerIDs, workerID)
	f.hadDeadline = hadDeadline
	var result *agentv1.StatQueryResult
	if query.GetLocalPath() != "" {
		f.localPaths = append(f.localPaths, query.GetLocalPath())
		if f.err == nil && f.localErr == nil && len(f.results) == 0 && f.replies == nil {
			result = &agentv1.StatQueryResult{
				State: f.local.GetState(),
				IsDir: f.local.GetIsDir(),
				Error: f.local.GetError(),
			}
		}
	} else {
		f.fsCalls = append(f.fsCalls, query.GetFs())
		f.remoteCalls = append(f.remoteCalls, query.GetRemote())
		f.calls = append(f.calls, query.GetFs()+"|"+query.GetRemote())
	}
	if len(f.results) > 0 {
		result = f.results[0]
		f.results = f.results[1:]
	} else if f.replies != nil {
		reply, ok := f.replies[query.GetFs()+"|"+query.GetRemote()]
		if !ok {
			err := fmt.Errorf("unexpected operations/stat call %q", query.GetFs()+"|"+query.GetRemote())
			f.mu.Unlock()
			return nil, err
		}
		result = statQueryResultFromReply(reply)
	}
	err := f.err
	f.mu.Unlock()
	return result, err
}

func statQueryResultFromReply(reply statReply) *agentv1.StatQueryResult {
	switch {
	case reply.status == 0 || reply.status == http.StatusOK:
		switch {
		case strings.Contains(reply.body, `"item":null`):
			return &agentv1.StatQueryResult{State: agentv1.StatPathState_STAT_PATH_STATE_ABSENT}
		case strings.Contains(reply.body, `"IsDir":true`):
			return &agentv1.StatQueryResult{State: agentv1.StatPathState_STAT_PATH_STATE_PRESENT, IsDir: true}
		default:
			return &agentv1.StatQueryResult{State: agentv1.StatPathState_STAT_PATH_STATE_PRESENT}
		}
	default:
		return &agentv1.StatQueryResult{
			State:      agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN,
			Error:      reply.body,
			HttpStatus: int32(reply.status),
		}
	}
}

// statProbe is one fs/stat call plus the routing evidence behind it.
type statProbe struct {
	body               map[string]any
	status             int
	rcloneCalls        []string
	localCalls         []string
	durableRcloneCalls int
	queries            *fakeAgentStatQueries
}

// statFixture describes the worker and remote a probe runs against.
type statFixture struct {
	remote *model.Remote
	fs     string
	// sub is the remote query parameter: set only by the directory browser,
	// which sends a bare "remote:" root plus a sub path.
	sub string
	// capabilities are the Agent capabilities the Worker advertises. The route
	// decision checks stat_local; the transient transport itself requires
	// stat_transient.
	capabilities []string
	// local is the POSIX answer. nil with localErr nil means "present, file".
	local    *agentv1.StatPathResult
	localErr error
	replies  map[string]statReply
	// agentStatQueries, when set, serves the transient best-effort stat route.
	agentStatQueries AgentStatQuerier
	// statResults is a shorthand for a fakeAgentStatQueries in order. It is
	// used by the rclone phase tests, where phase 1 and phase 2 each get one
	// transient query.
	statResults []*agentv1.StatQueryResult
	// statErr makes the transient query fail with this error.
	statErr error
	// logger, when set, is injected into the Server so a test can inspect the
	// probe's debug records.
	logger *zap.Logger
}

// runStatProbe registers one worker in region-a; remotes pinned to region-b are
// therefore reached cross-region, the same shape production uses for SFTP.
func runStatProbe(t *testing.T, tc statFixture) statProbe {
	t.Helper()
	st := store.NewMemory()
	if err := st.CreateRemote(tc.remote); err != nil {
		t.Fatal(err)
	}
	var rcloneCalls []string
	rcServer := newStatWorkerServer(t, tc.replies, &rcloneCalls)
	defer rcServer.Close()

	local := tc.local
	if local == nil && tc.localErr == nil {
		local = &agentv1.StatPathResult{State: agentv1.StatPathState_STAT_PATH_STATE_PRESENT}
	}
	worker := &statWorker{
		workerOperations: rcloneclient.New(rcServer.URL, "", ""),
		localResult:      local,
		localErr:         tc.localErr,
	}
	queries := tc.agentStatQueries
	var fakeQueries *fakeAgentStatQueries
	if queries == nil {
		fakeQueries = &fakeAgentStatQueries{results: tc.statResults, err: tc.statErr, replies: tc.replies, local: local, localErr: tc.localErr}
		queries = fakeQueries
	} else if f, ok := queries.(*fakeAgentStatQueries); ok {
		fakeQueries = f
	}
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-a", RCAddr: rcServer.URL,
		ConnectionState: "connected", SchedulingState: "enabled", Region: "region-a",
		AgentCapabilities: tc.capabilities,
	}); err != nil {
		t.Fatal(err)
	}

	region := tc.remote.Params[dmRegionParamKey]
	if region == "" {
		region = "region-a"
	}
	srv := &Server{Store: st, fsStatCache: newFsStatCache(), lg: tc.logger}
	srv.AgentStatQueries = queries
	srv.workerOperationsFactory = func(*model.Worker) workerOperations { return worker }
	for _, code := range []string{"region-a", "region-b"} {
		if err := st.CreateRegion(&model.Region{ID: code, Code: code, Name: code}); err != nil {
			t.Fatal(err)
		}
	}
	// fs 浏览接口需要认证用户（远端访问控制按用户名过滤）。
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "tester"})
	out, err := srv.humaFsStat(ctx, &fsStatInput{FS: tc.fs, Remote: tc.sub, Region: region})
	probe := statProbe{rcloneCalls: rcloneCalls, localCalls: worker.localCalls, durableRcloneCalls: worker.rcloneCalls, queries: fakeQueries}
	if fakeQueries != nil {
		probe.rcloneCalls = fakeQueries.calls
	}
	if err != nil {
		var aerr *apiError
		if !asAPIError(err, &aerr) {
			t.Fatalf("stat failed with a non-API error: %v", err)
		}
		probe.status = aerr.status
		return probe
	}
	body, marshalErr := json.Marshal(out.Body)
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	if unmarshalErr := json.Unmarshal(body, &probe.body); unmarshalErr != nil {
		t.Fatal(unmarshalErr)
	}
	probe.status = http.StatusOK
	return probe
}

// asAPIError is errors.As for *apiError, which is what humaFsStat returns.
func asAPIError(err error, target **apiError) bool {
	aerr, ok := err.(*apiError)
	if ok {
		*target = aerr
	}
	return ok
}

// sftpRemote lives in region-b, so the region-a worker stats it over the
// remote's sftp backend as fs="vepfs:/".
func sftpRemote() *model.Remote {
	return &model.Remote{
		ID: "remote-sftp", Name: "vepfs", Type: "local",
		Params: map[string]string{dmRegionParamKey: "region-b", model.SFTPEnabledParamKey: "true", "host": "h", "user": "root"},
	}
}

// sftpLocalRemote is the same merged filesystem remote but in the worker's own
// region, so the Worker reads the mount point directly (route B).
func sftpLocalRemote() *model.Remote {
	return &model.Remote{
		ID: "remote-sftp-local", Name: "vepfs", Type: "local",
		Params:      map[string]string{dmRegionParamKey: "region-a", model.SFTPEnabledParamKey: "true", "host": "h", "user": "root"},
		MountPoints: []string{"/mnt/vepfs"},
	}
}

// localRemote lives in region-a, so the worker stats its mount path directly.
func localRemote() *model.Remote {
	return &model.Remote{
		ID: "remote-local", Name: "nas", Type: "local",
		Params: map[string]string{dmRegionParamKey: "region-a"}, MountPoints: []string{"/"},
	}
}

// aliasLocalRemote is the aliased local fixture: display /mnt/public-data/
// maps to actual /mnt/public-data-a1/, which is also its mount point.
func aliasLocalRemote() *model.Remote {
	return &model.Remote{
		ID: "remote-local-alias", Name: "nas", Type: "local",
		Params: map[string]string{
			dmRegionParamKey:          "region-a",
			model.PathDisplayParamKey: "/mnt/public-data/",
			model.PathActualParamKey:  "/mnt/public-data-a1/",
		},
		MountPoints: []string{"/mnt/public-data-a1"},
	}
}

// regionlessLocalRemote has no dm_region, so the region rules cannot prove the
// selected Worker is co-located with the data (see the regionless test).
func regionlessLocalRemote() *model.Remote {
	return &model.Remote{
		ID: "remote-local-noregion", Name: "nas", Type: "local",
		Params: map[string]string{}, MountPoints: []string{"/"},
	}
}

func s3Remote() *model.Remote {
	return &model.Remote{ID: "remote-s3", Name: "store", Type: "s3", Params: map[string]string{}}
}

func TestLocalProbePath(t *testing.T) {
	cases := []struct {
		root, sub, want string
	}{
		{"/", "/data/set", "/data/set"},
		{"/", "", "/"},
		{"/mnt/nas", "/data/set", "/mnt/nas/data/set"},
		{"/mnt/nas/", "data/set", "/mnt/nas/data/set"},
		{"/mnt/nas", "", "/mnt/nas"},
		// Alias conversion produces a path that already contains the root.
		{"/tmp", "/tmp/data", "/tmp/data"},
		// Cross-region SFTP: the fs is the named remote.
		{"vepfs:", "/tmp/1.txt", "vepfs:/tmp/1.txt"},
		{"vepfs:/", "/tmp/1.txt", "vepfs:/tmp/1.txt"},
		// A relative sub path under the fs root still needs the leading slash.
		{"/", "data/set", "/data/set"},
		{"vepfs:/", "tmp/1.txt", "vepfs:/tmp/1.txt"},
		// A named remote with a configured root: the sub path repeats the root,
		// but the name prefix must not hide the comparison.
		{"vepfs:/mnt/nas", "/mnt/nas/data", "vepfs:/mnt/nas/data"},
	}
	for _, tc := range cases {
		if got := localProbePath(tc.root, tc.sub); got != tc.want {
			t.Errorf("localProbePath(%q, %q) = %q, want %q", tc.root, tc.sub, got, tc.want)
		}
	}
}

// TestProbePathJoinsAgree pins the invariant the shared join already enforces
// structurally: for any root a worker-local path can have, the POSIX route and
// the rclone route produce the same string. If they diverged, one route would
// report "exists" while the other reported "does not exist" for the same input,
// and neither result would look wrong on its own.
//
// The two call sites now share joinRootSubPath, so this test cannot fail by
// drift alone — that is the point. It fails if someone reintroduces a second
// copy of the join (the routes then differ on a case below), and it documents
// the equivalence readers should preserve.
//
// The roots below are exactly the ones canStatLocally lets through (absolute,
// no remote name), so every case compares two reachable routes rather than a
// hypothetical pair.
func TestProbePathJoinsAgree(t *testing.T) {
	roots := []string{"/", "/data", "/mnt/nas", "/mnt/nas/", "/mnt/a", "/tmp"}
	subs := []string{
		"", "data", "/data", "data/set", "/data/set",
		"../etc/passwd", "./data", "a/b/c",
	}
	// Sub paths that already contain the root, the alias-conversion shape.
	for _, root := range roots {
		if root != "/" {
			subs = append(subs, root, root+"/data", root+"x/data")
		}
	}
	for _, root := range roots {
		for _, sub := range subs {
			local, ok := localStatPathForWorker(root, sub)
			if !ok {
				t.Fatalf("localStatPathForWorker(%q, %q) rejected a worker-local root", root, sub)
			}
			if probe := localProbePath(root, sub); probe != local {
				t.Errorf("routes disagree for root=%q sub=%q: POSIX=%q rclone=%q",
					root, sub, local, probe)
			}
		}
	}
}

// TestLocalStatPathForWorker pins the POSIX route's prefix rule: a worker-local
// root is absolute and has no remote name, and anything else must be rejected so
// the caller falls back to rclone rather than statting a path this Worker cannot
// see. The join itself is covered by TestProbePathJoinsAgree.
func TestLocalStatPathForWorker(t *testing.T) {
	cases := []struct {
		root, sub, want string
		ok              bool
	}{
		{"/", "/data/set", "/data/set", true},
		{"/", "", "/", true},
		{"/mnt/nas", "/data/set", "/mnt/nas/data/set", true},
		{"/mnt/nas/", "data/set", "/mnt/nas/data/set", true},
		{"/mnt/nas", "", "/mnt/nas", true},
		// Alias conversion produces a path that already contains the root.
		{"/tmp", "/tmp/data", "/tmp/data", true},
		// A relative sub path under the root still needs the leading slash.
		{"/", "data/set", "/data/set", true},
		// Segment-boundary guard: root "/mnt/a" must not swallow "/mnt/ab/c".
		{"/mnt/a", "/mnt/ab/c", "/mnt/a/mnt/ab/c", true},
		// A remote name means the path is not worker-local: reject, never join.
		{"vepfs:/mnt/nas", "/data", "", false},
		{"vepfs:", "", "", false},
		// An rclone on-the-fly spec is not a filesystem path either.
		{":local,links:/data", "", "", false},
		// An empty or relative root cannot be joined into an absolute path.
		{"", "/data", "", false},
		{"data", "set", "", false},
	}
	for _, tc := range cases {
		got, ok := localStatPathForWorker(tc.root, tc.sub)
		if ok != tc.ok || got != tc.want {
			t.Errorf("localStatPathForWorker(%q, %q) = (%q, %v), want (%q, %v)",
				tc.root, tc.sub, got, ok, tc.want, tc.ok)
		}
	}
}

func TestSplitWholePath(t *testing.T) {
	cases := []struct {
		name, fs, remote   string
		wantFS, wantRemote string
	}{
		// The directory browser sends a bare root plus a sub path: keep both.
		{"browse form", "nas:", "/data/set", "nas:", "/data/set"},
		// Path validation puts the whole path in fs: split it.
		{"whole path", "nas:/data/set", "", "nas:", "/data/set"},
		// A bare "name:" root has no sub path to split off.
		{"bare root", "nas:", "", "nas:", ""},
		// A bare local path has no remote name at all.
		{"bare local path", "/data/set", "", "/data/set", ""},
		// A leading colon is an on-the-fly spec, not a remote name.
		{"on-the-fly spec", ":local,links:/data", "", ":local,links:/data", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotFS, gotRemote := splitWholePath(tc.fs, tc.remote)
			if gotFS != tc.wantFS || gotRemote != tc.wantRemote {
				t.Fatalf("splitWholePath(%q, %q) = (%q, %q), want (%q, %q)",
					tc.fs, tc.remote, gotFS, gotRemote, tc.wantFS, tc.wantRemote)
			}
		})
	}
}

func TestIsDirectoryNotFoundErrMatchesAgentWrappedError(t *testing.T) {
	err := fmt.Errorf("Agent command stat failed: rc call operations/stat failed: status=404 body={\n\t\"error\": \"directory not found\"\n}")
	if !isDirectoryNotFoundErr(err) {
		t.Fatal("the Agent's wrapped 404 must be recognised as a missing directory")
	}
	if isDirectoryNotFoundErr(fmt.Errorf("Agent command stat failed: status=500 body={\"error\":\"boom\"}")) {
		t.Fatal("a non-404 error must not be treated as a missing directory")
	}
}

// TestHandleFsStatRouteRclone covers the paths that must keep going through
// rclone: a cross-region SFTP remote and an S3 remote. Replies replay what
// rclone returned on a real remote.
func TestHandleFsStatRouteRclone(t *testing.T) {
	cases := []struct {
		name    string
		fixture statFixture
		want    map[string]any
		calls   []string
	}{
		{
			// The sub-path form answers files and directories whose parent is
			// small without listing the target, so it wins the first phase.
			name:    "sftp file",
			fixture: statFixture{remote: sftpRemote(), fs: "vepfs:/tmp/1.txt", replies: map[string]statReply{"vepfs:/|/tmp/1.txt": {body: statFile}}},
			want:    map[string]any{"exists": true, "is_dir": false},
			calls:   []string{"vepfs:/|/tmp/1.txt"},
		},
		{
			name:    "sftp directory",
			fixture: statFixture{remote: sftpRemote(), fs: "vepfs:/tmp/tmux-0", replies: map[string]statReply{"vepfs:/|/tmp/tmux-0": {body: statDir}}},
			want:    map[string]any{"exists": true, "is_dir": true},
			calls:   []string{"vepfs:/|/tmp/tmux-0"},
		},
		{
			// Some backends answer null for a directory in the sub-path form;
			// the root form then resolves it.
			name: "sftp directory falls back to root stat",
			fixture: statFixture{remote: sftpRemote(), fs: "vepfs:/tmp/tmux-0", replies: map[string]statReply{
				"vepfs:/|/tmp/tmux-0": {body: statNull},
				"vepfs:/tmp/tmux-0|":  {body: statDir},
			}},
			want:  map[string]any{"exists": true, "is_dir": true},
			calls: []string{"vepfs:/|/tmp/tmux-0", "vepfs:/tmp/tmux-0|"},
		},
		{
			name: "sftp missing path",
			fixture: statFixture{remote: sftpRemote(), fs: "vepfs:/tmp/nope", replies: map[string]statReply{
				"vepfs:/|/tmp/nope": {body: statNull},
				"vepfs:/tmp/nope|":  {status: http.StatusNotFound, body: statNotFound},
			}},
			want:  map[string]any{"exists": false},
			calls: []string{"vepfs:/|/tmp/nope", "vepfs:/tmp/nope|"},
		},
		{
			name:    "s3 missing prefix skips fallback",
			fixture: statFixture{remote: s3Remote(), fs: "store:test/usertmp/nope", replies: map[string]statReply{"store:|test/usertmp/nope": {body: statNull}}},
			want:    map[string]any{"exists": false},
			calls:   []string{"store:|test/usertmp/nope"},
		},
		{
			// The directory browser sends the bare root plus the sub path. For
			// a bucket prefix whose name also exists as an object, the trailing
			// slash is the only way to ask operations/stat for the directory.
			name: "s3 split form keeps directory trailing slash",
			fixture: statFixture{remote: s3Remote(), fs: "store:", sub: "test/usertmp/first/", replies: map[string]statReply{
				"store:|test/usertmp/first/": {body: statDir},
			}},
			want:  map[string]any{"exists": true, "is_dir": true},
			calls: []string{"store:|test/usertmp/first/"},
		},
		{
			name: "s3 split form unslashed object",
			fixture: statFixture{remote: s3Remote(), fs: "store:", sub: "test/usertmp/first", replies: map[string]statReply{
				"store:|test/usertmp/first": {body: statFile},
			}},
			want:  map[string]any{"exists": true, "is_dir": false},
			calls: []string{"store:|test/usertmp/first"},
		},
		{
			name: "s3 bucket root uses fallback",
			fixture: statFixture{remote: s3Remote(), fs: "store:test", replies: map[string]statReply{
				"store:|test": {body: statNull},
				"store:test|": {body: statDir},
			}},
			want:  map[string]any{"exists": true, "is_dir": true},
			calls: []string{"store:|test", "store:test|"},
		},
		{
			// Phase 2 stats the whole path as its own fs root. rclone refuses
			// that form for a single file with "is a file not a directory",
			// which is the answer: the target exists and is a file.
			name: "sftp file resolved by phase-2 root stat",
			fixture: statFixture{remote: sftpRemote(), fs: "vepfs:/tmp/1.txt", replies: map[string]statReply{
				"vepfs:/|/tmp/1.txt": {body: statNull},
				"vepfs:/tmp/1.txt|":  {status: http.StatusInternalServerError, body: statIsFile},
			}},
			want:  map[string]any{"exists": true, "is_dir": false},
			calls: []string{"vepfs:/|/tmp/1.txt", "vepfs:/tmp/1.txt|"},
		},
		{
			name: "s3 missing bucket",
			fixture: statFixture{remote: s3Remote(), fs: "store:nope-bucket/", replies: map[string]statReply{
				"store:|nope-bucket/": {body: statNull},
				"store:nope-bucket/|": {status: http.StatusNotFound, body: statNotFound},
			}},
			want:  map[string]any{"exists": false},
			calls: []string{"store:|nope-bucket/", "store:nope-bucket/|"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			probe := runStatProbe(t, tc.fixture)
			if probe.status != http.StatusOK {
				t.Fatalf("status = %d, want 200", probe.status)
			}
			assertStatBody(t, probe.body, tc.want)
			assertStrings(t, "rclone calls", probe.rcloneCalls, tc.calls)
			if len(probe.localCalls) != 0 {
				t.Fatalf("StatLocal calls = %q, want none on the rclone route", probe.localCalls)
			}
			if probe.durableRcloneCalls != 0 {
				t.Fatalf("durable Stat calls = %d, want none on the transient route", probe.durableRcloneCalls)
			}
		})
	}

	t.Run("phase-2 non-404 directory-not-found error is not absent", func(t *testing.T) {
		probe := runStatProbe(t, statFixture{
			remote: sftpRemote(), fs: "vepfs:/tmp/nope",
			replies: map[string]statReply{
				"vepfs:/|/tmp/nope": {body: statNull},
				// Same phrase, but the HTTP status is 500: this is a failed
				// probe, not proof that the directory is missing.
				"vepfs:/tmp/nope|": {status: http.StatusInternalServerError, body: statNotFound},
			},
		})
		if probe.status != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502 for a non-404 directory-not-found error", probe.status)
		}
		if probe.body != nil {
			t.Fatalf("body = %v, want none", probe.body)
		}
	})
}

// TestHandleFsStatLogsS3MissingAtDebug records the one probe shape that is
// pathological for the rclone/S3 backend: an absent path, where rclone has to
// enumerate the parent. The line has to identify worker and path so an
// operator can find who caused the burst, while present paths and non-S3
// remotes stay out of it.
func TestHandleFsStatLogsS3MissingAtDebug(t *testing.T) {
	t.Run("s3 missing path is logged", func(t *testing.T) {
		core, observed := observer.New(zapcore.DebugLevel)
		probe := runStatProbe(t, statFixture{
			remote: s3Remote(), fs: "store:test/usertmp/nope",
			replies: map[string]statReply{"store:|test/usertmp/nope": {body: statNull}},
			logger:  zap.New(core),
		})
		if probe.status != http.StatusOK {
			t.Fatalf("status = %d, want 200", probe.status)
		}
		entries := observed.FilterMessage("fs stat: s3 path does not exist").All()
		if len(entries) != 1 {
			t.Fatalf("s3 missing log entries = %d, want 1: %+v", len(entries), observed.All())
		}
		if entries[0].Level != zapcore.DebugLevel {
			t.Fatalf("log level = %s, want debug", entries[0].Level)
		}
		fields := entries[0].ContextMap()
		for key, want := range map[string]any{
			"route":         "rclone",
			"fs":            "store:test/usertmp/nope",
			"resolved_fs":   "store:",
			"remote":        "test/usertmp/nope",
			"remote_type":   "s3",
			"username":      "tester",
			"worker_id":     "worker-a",
			"worker_region": "region-a",
		} {
			if fields[key] != want {
				t.Errorf("field %q = %v, want %v", key, fields[key], want)
			}
		}
	})

	t.Run("s3 existing path is not logged", func(t *testing.T) {
		core, observed := observer.New(zapcore.DebugLevel)
		probe := runStatProbe(t, statFixture{
			remote: s3Remote(), fs: "store:test/usertmp/here",
			replies: map[string]statReply{"store:|test/usertmp/here": {body: statFile}},
			logger:  zap.New(core),
		})
		if probe.status != http.StatusOK {
			t.Fatalf("status = %d, want 200", probe.status)
		}
		if entries := observed.FilterMessage("fs stat: s3 path does not exist").All(); len(entries) != 0 {
			t.Fatalf("existing s3 path was logged: %+v", entries)
		}
	})

	t.Run("non-s3 missing path is not logged", func(t *testing.T) {
		core, observed := observer.New(zapcore.DebugLevel)
		probe := runStatProbe(t, statFixture{
			remote: sftpRemote(), fs: "vepfs:/tmp/nope",
			replies: map[string]statReply{
				"vepfs:/|/tmp/nope": {body: statNull},
				"vepfs:/tmp/nope|":  {status: http.StatusNotFound, body: statNotFound},
			},
			logger: zap.New(core),
		})
		if probe.status != http.StatusOK {
			t.Fatalf("status = %d, want 200", probe.status)
		}
		if entries := observed.FilterMessage("fs stat: s3 path does not exist").All(); len(entries) != 0 {
			t.Fatalf("non-s3 missing path was logged: %+v", entries)
		}
	})
}

// Every real probe gets one completion line with its elapsed time, so an
// operator can pair probing/completed lines per Worker to see how many probes
// are in flight and whether their latency grows with that number.
func TestHandleFsStatLogsProbeCompletedAtDebug(t *testing.T) {
	cases := []struct {
		name    string
		fixture statFixture
		route   string
	}{
		{
			name: "rclone route",
			fixture: statFixture{
				remote: s3Remote(), fs: "store:test/usertmp/here",
				replies: map[string]statReply{"store:|test/usertmp/here": {body: statFile}},
			},
			route: "rclone",
		},
		{
			name: "local route",
			fixture: statFixture{
				remote: localRemote(), fs: "nas:/data/file.txt",
				capabilities: []string{"stat_local", "stat_transient"},
				local:        &agentv1.StatPathResult{State: agentv1.StatPathState_STAT_PATH_STATE_PRESENT},
			},
			route: "local",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			core, observed := observer.New(zapcore.DebugLevel)
			tc.fixture.logger = zap.New(core)
			probe := runStatProbe(t, tc.fixture)
			if probe.status != http.StatusOK {
				t.Fatalf("status = %d, want 200", probe.status)
			}
			entries := observed.FilterMessage("fs stat: probe completed").All()
			if len(entries) != 1 {
				t.Fatalf("probe completed logs = %d, want 1: %+v", len(entries), observed.All())
			}
			fields := entries[0].ContextMap()
			if fields["route"] != tc.route || fields["worker_id"] != "worker-a" {
				t.Fatalf("probe completed fields = %#v", fields)
			}
			if _, ok := fields["elapsed_ms"].(float64); !ok {
				t.Fatalf("probe completed lacks elapsed_ms: %#v", fields)
			}
			if fields["state"] != agentv1.StatPathState_STAT_PATH_STATE_PRESENT.String() {
				t.Fatalf("state field = %v, want PRESENT", fields["state"])
			}
			if _, ok := fields["is_dir"].(bool); !ok {
				t.Fatalf("probe completed lacks is_dir: %#v", fields)
			}
		})
	}
}

// TestHandleFsStatRouteLocal covers the new POSIX route: a worker-local path
// must be answered without touching rclone at all.
func TestHandleFsStatRouteLocal(t *testing.T) {
	present := func(isDir bool) *agentv1.StatPathResult {
		return &agentv1.StatPathResult{State: agentv1.StatPathState_STAT_PATH_STATE_PRESENT, IsDir: isDir}
	}
	cases := []struct {
		name      string
		fixture   statFixture
		want      map[string]any
		wantPaths []string
	}{
		{
			name: "same-region local file",
			fixture: statFixture{
				remote: localRemote(), fs: "nas:/data/file.txt",
				capabilities: []string{"stat_local", "stat_transient"}, local: present(false),
			},
			want:      map[string]any{"exists": true, "is_dir": false},
			wantPaths: []string{"/data/file.txt"},
		},
		{
			name: "same-region local directory",
			fixture: statFixture{
				remote: localRemote(), fs: "nas:/data/set",
				capabilities: []string{"stat_local", "stat_transient"}, local: present(true),
			},
			want:      map[string]any{"exists": true, "is_dir": true},
			wantPaths: []string{"/data/set"},
		},
		{
			name: "same-region local missing path",
			fixture: statFixture{
				remote: localRemote(), fs: "nas:/data/nope",
				capabilities: []string{"stat_local", "stat_transient"},
				local:        &agentv1.StatPathResult{State: agentv1.StatPathState_STAT_PATH_STATE_ABSENT},
			},
			want:      map[string]any{"exists": false},
			wantPaths: []string{"/data/nope"},
		},
		{
			// The directory browser splits the path: fs is the bare root and
			// remote carries the sub path. The local route must handle both
			// shapes, otherwise browsing a local remote stays slow.
			name: "browse form splits root and sub path",
			fixture: statFixture{
				remote: localRemote(), fs: "nas:", sub: "/data/set",
				capabilities: []string{"stat_local", "stat_transient"}, local: present(true),
			},
			want:      map[string]any{"exists": true, "is_dir": true},
			wantPaths: []string{"/data/set"},
		},
		{
			// A split-form local file with a trailing slash on remote is the
			// shape path validation / the picker can send. Before the transient
			// route, aliasFSBrowse trimmed it, so the POSIX route must probe the
			// file itself instead of lstat-ing "file.txt/" (ENOTDIR -> 502).
			name: "browse form local file trims remote trailing slash",
			fixture: statFixture{
				remote: aliasLocalRemote(), fs: "nas:", sub: "/mnt/public-data/user/file.txt/",
				capabilities: []string{"stat_local", "stat_transient"}, local: present(false),
			},
			want:      map[string]any{"exists": true, "is_dir": false},
			wantPaths: []string{"/mnt/public-data-a1/user/file.txt"},
		},
		{
			// Route B: a merged filesystem remote served by a same-region
			// Worker reads the mount point directly, so it is worker-local too.
			name: "same-region sftp mount",
			fixture: statFixture{
				remote: sftpLocalRemote(), fs: "vepfs:/mnt/vepfs/data/set",
				capabilities: []string{"stat_local", "stat_transient"}, local: present(true),
			},
			want:      map[string]any{"exists": true, "is_dir": true},
			wantPaths: []string{"/mnt/vepfs/data/set"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			probe := runStatProbe(t, tc.fixture)
			if probe.status != http.StatusOK {
				t.Fatalf("status = %d, want 200", probe.status)
			}
			assertStatBody(t, probe.body, tc.want)
			assertStrings(t, "transient local paths", probe.queries.localPaths, tc.wantPaths)
			if len(probe.rcloneCalls) != 0 {
				t.Fatalf("rclone calls = %q, want none on the local route", probe.rcloneCalls)
			}
			if probe.durableRcloneCalls != 0 {
				t.Fatalf("durable Stat calls = %d, want none on the local transient route", probe.durableRcloneCalls)
			}
		})
	}
}

// TestHandleFsStatLocalTransient covers the direct best-effort route used by
// current Agents. Every /api/fs/stat probe, local or rclone, must use the
// transient query; the durable Stat/StatLocal commands are never called.
func TestHandleFsStatLocalTransient(t *testing.T) {
	present := func(isDir bool) *agentv1.StatPathResult {
		return &agentv1.StatPathResult{State: agentv1.StatPathState_STAT_PATH_STATE_PRESENT, IsDir: isDir}
	}
	t.Run("transient success skips the durable command", func(t *testing.T) {
		queries := &fakeAgentStatQueries{results: []*agentv1.StatQueryResult{{
			State: agentv1.StatPathState_STAT_PATH_STATE_PRESENT,
			IsDir: true,
		}}}
		probe := runStatProbe(t, statFixture{
			remote: localRemote(), fs: "nas:/data/set",
			capabilities:     []string{"stat_local", "stat_transient"},
			local:            present(false),
			agentStatQueries: queries,
		})
		if probe.status != http.StatusOK {
			t.Fatalf("status = %d, want 200", probe.status)
		}
		assertStatBody(t, probe.body, map[string]any{"exists": true, "is_dir": true})
		if len(probe.localCalls) != 0 {
			t.Fatalf("durable StatLocal calls = %q, want none when transient succeeds", probe.localCalls)
		}
		assertStrings(t, "transient paths", queries.localPaths, []string{"/data/set"})
		assertStrings(t, "transient workers", queries.workerIDs, []string{"worker-a"})
		if !queries.hadDeadline {
			t.Fatal("transient query context must carry a deadline")
		}
	})

	for _, code := range []codes.Code{codes.ResourceExhausted, codes.Unavailable} {
		t.Run("transient "+code.String()+" is final", func(t *testing.T) {
			queries := &fakeAgentStatQueries{err: status.Error(code, "transient unavailable")}
			probe := runStatProbe(t, statFixture{
				remote: localRemote(), fs: "nas:/data/set",
				capabilities:     []string{"stat_local", "stat_transient"},
				local:            present(true),
				agentStatQueries: queries,
			})
			if probe.status != http.StatusBadGateway {
				t.Fatalf("status = %d, want 502 without a durable fallback", probe.status)
			}
			if len(probe.localCalls) != 0 {
				t.Fatalf("durable StatLocal calls = %q, want none", probe.localCalls)
			}
			if len(queries.localPaths) != 1 {
				t.Fatalf("transient paths = %q, want one call", queries.localPaths)
			}
		})
	}

	t.Run("unsupported Agent returns 503 without a durable fallback", func(t *testing.T) {
		queries := &fakeAgentStatQueries{err: status.Error(codes.FailedPrecondition, "Agent does not support transient stat")}
		probe := runStatProbe(t, statFixture{
			remote: localRemote(), fs: "nas:/data/set",
			capabilities:     []string{"stat_local"},
			agentStatQueries: queries,
		})
		if probe.status != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503 for an Agent without stat_transient", probe.status)
		}
		if len(queries.localPaths) != 1 {
			t.Fatalf("transient paths = %q, want one call", queries.localPaths)
		}
	})

	t.Run("transient timeout is final", func(t *testing.T) {
		queries := &fakeAgentStatQueries{err: context.DeadlineExceeded}
		probe := runStatProbe(t, statFixture{
			remote: localRemote(), fs: "nas:/data/set",
			capabilities:     []string{"stat_local", "stat_transient"},
			local:            present(true),
			agentStatQueries: queries,
		})
		if probe.status != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504 for a transient timeout", probe.status)
		}
		if len(probe.localCalls) != 0 {
			t.Fatalf("durable StatLocal calls = %q, want none after a transient timeout", probe.localCalls)
		}
	})

	t.Run("grpc transient timeout is final", func(t *testing.T) {
		queries := &fakeAgentStatQueries{err: status.Error(codes.DeadlineExceeded, "query timeout")}
		probe := runStatProbe(t, statFixture{
			remote: localRemote(), fs: "nas:/data/set",
			capabilities:     []string{"stat_local", "stat_transient"},
			local:            present(true),
			agentStatQueries: queries,
		})
		if probe.status != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504 for a transient timeout", probe.status)
		}
		if len(probe.localCalls) != 0 {
			t.Fatalf("durable StatLocal calls = %q, want none after a transient timeout", probe.localCalls)
		}
	})
}

// TestHandleFsStatLocalRouteRejections covers every reason the local route must
// stand down. Each one, if it fired, would report "does not exist" for data that
// is present somewhere else — the most dangerous answer this endpoint can give.
func TestHandleFsStatLocalRouteRejections(t *testing.T) {
	present := &agentv1.StatPathResult{State: agentv1.StatPathState_STAT_PATH_STATE_PRESENT}

	t.Run("agent without stat_local uses the rclone transient route", func(t *testing.T) {
		probe := runStatProbe(t, statFixture{
			remote: localRemote(), fs: "nas:/data/set",
			capabilities: []string{"stat_transient"},
			replies:      map[string]statReply{"/|/data/set": {body: statDir}},
		})
		if probe.status != http.StatusOK {
			t.Fatalf("status = %d, want 200", probe.status)
		}
		assertStrings(t, "rclone calls", probe.rcloneCalls, []string{"/|/data/set"})
		if len(probe.localCalls) != 0 {
			t.Fatalf("StatLocal calls = %q, want none for an Agent without the capability", probe.localCalls)
		}
	})

	t.Run("cross-region sftp stays on rclone", func(t *testing.T) {
		// The remote lives in region-b; the only Worker is in region-a, so it
		// cannot see the mount point. A POSIX stat here would answer "absent".
		probe := runStatProbe(t, statFixture{
			remote: sftpRemote(), fs: "vepfs:/tmp/1.txt",
			capabilities: []string{"stat_local", "stat_transient"}, local: present,
			replies: map[string]statReply{"vepfs:/|/tmp/1.txt": {body: statFile}},
		})
		if probe.status != http.StatusOK {
			t.Fatalf("status = %d, want 200", probe.status)
		}
		assertStrings(t, "rclone calls", probe.rcloneCalls, []string{"vepfs:/|/tmp/1.txt"})
		if len(probe.localCalls) != 0 {
			t.Fatalf("StatLocal calls = %q, want none for a cross-region remote", probe.localCalls)
		}
	})

	t.Run("remote without dm_region stays on rclone", func(t *testing.T) {
		// Without a region there is no proof the Worker is co-located with the
		// data, so the local route must not fire even though the remote is
		// local and the Worker advertises the capability.
		probe := runStatProbe(t, statFixture{
			remote: regionlessLocalRemote(), fs: "nas:/data/set",
			capabilities: []string{"stat_local", "stat_transient"}, local: present,
			replies: map[string]statReply{"/|/data/set": {body: statDir}},
		})
		if probe.status != http.StatusOK {
			t.Fatalf("status = %d, want 200", probe.status)
		}
		assertStrings(t, "rclone calls", probe.rcloneCalls, []string{"/|/data/set"})
		if len(probe.localCalls) != 0 {
			t.Fatalf("StatLocal calls = %q, want none without a remote region", probe.localCalls)
		}
	})

	t.Run("s3 stays on rclone", func(t *testing.T) {
		probe := runStatProbe(t, statFixture{
			remote: s3Remote(), fs: "store:test",
			capabilities: []string{"stat_local", "stat_transient"}, local: present,
			replies: map[string]statReply{
				"store:|test": {body: statNull},
				"store:test|": {body: statDir},
			},
		})
		if probe.status != http.StatusOK {
			t.Fatalf("status = %d, want 200", probe.status)
		}
		if len(probe.localCalls) != 0 {
			t.Fatalf("StatLocal calls = %q, want none for a network backend", probe.localCalls)
		}
	})
}

// TestHandleFsStatUnknownIsNotAbsent pins the three-valued contract: a failed
// probe must surface as an error, never as exists=false. The old rclone path
// reported a permission error as "does not exist", which sends users to create a
// directory that is already there.
func TestHandleFsStatUnknownIsNotAbsent(t *testing.T) {
	t.Run("permission error is a 502", func(t *testing.T) {
		probe := runStatProbe(t, statFixture{
			remote: localRemote(), fs: "nas:/data/locked",
			capabilities: []string{"stat_local", "stat_transient"},
			local:        &agentv1.StatPathResult{State: agentv1.StatPathState_STAT_PATH_STATE_UNKNOWN, Error: "permission denied"},
		})
		if probe.status != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502 for an inconclusive probe", probe.status)
		}
		if probe.body != nil {
			t.Fatalf("body = %v, want none: an inconclusive probe must not answer exists", probe.body)
		}
	})

	// UNSPECIFIED is what a default-constructed or truncated Agent result
	// carries. It must fail closed: the zero value is not evidence of absence.
	t.Run("unspecified state is not absent", func(t *testing.T) {
		probe := runStatProbe(t, statFixture{
			remote: localRemote(), fs: "nas:/data/set",
			capabilities: []string{"stat_local", "stat_transient"},
			local:        &agentv1.StatPathResult{State: agentv1.StatPathState_STAT_PATH_STATE_UNSPECIFIED},
		})
		if probe.status != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502: the zero state must not read as absent", probe.status)
		}
		if probe.body != nil {
			t.Fatalf("body = %v, want none", probe.body)
		}
	})

	t.Run("nil result is a 502", func(t *testing.T) {
		probe := runStatProbe(t, statFixture{
			remote: localRemote(), fs: "nas:/data/set",
			capabilities: []string{"stat_local"},
			local:        nil, localErr: nil,
		})
		// runStatProbe substitutes a PRESENT result when local is nil and
		// localErr is nil, so drive the nil case directly.
		_ = probe
		if out, err := mapStatPathResult(nil); err == nil || out != nil {
			t.Fatalf("mapStatPathResult(nil) = (%v, %v), want an error and no body", out, err)
		}
	})

	t.Run("agent transport failure is a 502", func(t *testing.T) {
		probe := runStatProbe(t, statFixture{
			remote: localRemote(), fs: "nas:/data/set",
			capabilities: []string{"stat_local", "stat_transient"},
			localErr:     fmt.Errorf("Agent command stat_path failed: worker disconnected"),
		})
		if probe.status != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502", probe.status)
		}
	})
}

func assertStatBody(t *testing.T, body, want map[string]any) {
	t.Helper()
	if len(body) != len(want) {
		t.Fatalf("body = %v, want %v", body, want)
	}
	for k, v := range want {
		if body[k] != v {
			t.Fatalf("body = %v, want %v", body, want)
		}
	}
}

func assertStrings(t *testing.T, label string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s = %q, want %q", label, got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s = %q, want %q", label, got, want)
		}
	}
}

// TestHandleFsStatReportsCallerCancellationAs499 pins the cancellation status: a
// canceled caller is not a server fault. Without the explicit mapping huma turns
// the bare context.Canceled into a 500 and the HTTP middleware records a fake
// request error every time a user closes the picker mid-probe.
func TestHandleFsStatReportsCallerCancellationAs499(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRemote(s3Remote()); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	defer close(release)
	started := make(chan struct{}, 1)
	blocking := &blockingStatQueries{started: started, release: release}
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-a", RCAddr: "http://worker-a", ConnectionState: "connected",
		SchedulingState: "enabled", Region: "region-a",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRegion(&model.Region{ID: "region-a", Code: "region-a", Name: "region-a"}); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: st, fsStatCache: newFsStatCache(), AgentStatQueries: blocking}

	ctx, cancel := context.WithCancel(auth.WithUser(context.Background(), &auth.User{Username: "tester"}))
	done := make(chan error, 1)
	go func() {
		_, err := srv.humaFsStat(ctx, &fsStatInput{FS: "store:/data", Region: "region-a"})
		done <- err
	}()
	<-started
	cancel()

	var aerr *apiError
	select {
	case err := <-done:
		if !asAPIError(err, &aerr) {
			t.Fatalf("cancellation returned a non-API error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not return after the caller canceled")
	}
	if aerr.status != statusClientClosedRequest {
		t.Fatalf("cancellation status = %d, want %d", aerr.status, statusClientClosedRequest)
	}
}

// blockingStatQueries blocks the transient rclone stat until release closes,
// so the test can cancel the caller while the probe is in flight.
type blockingStatQueries struct {
	started chan struct{}
	release <-chan struct{}
}

func (b *blockingStatQueries) QueryStat(ctx context.Context, _ string, _ *agentv1.StatQuery) (*agentv1.StatQueryResult, error) {
	b.started <- struct{}{}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.release:
		return &agentv1.StatQueryResult{State: agentv1.StatPathState_STAT_PATH_STATE_PRESENT, IsDir: true}, nil
	}
}

// TestHandleFsStatCoalescesRepeatedProbes proves the handler-level cache: a
// second identical probe within the TTL is served from the cache instead of
// hitting the Worker again. This is the storm guard for the picker re-probing
// the same path.
func TestHandleFsStatCoalescesRepeatedProbes(t *testing.T) {
	st := store.NewMemory()
	remote := sftpRemote()
	if err := st.CreateRemote(remote); err != nil {
		t.Fatal(err)
	}
	var rclonCalls []string
	rcServer := newStatWorkerServer(t, map[string]statReply{"vepfs:/|/tmp/1.txt": {body: statFile}}, &rclonCalls)
	defer rcServer.Close()
	worker := &statWorker{workerOperations: rcloneclient.New(rcServer.URL, "", "")}
	if err := st.RegisterWorker(&model.Worker{
		ID: "worker-a", RCAddr: rcServer.URL, ConnectionState: "connected",
		SchedulingState: "enabled", Region: "region-a",
	}); err != nil {
		t.Fatal(err)
	}
	for _, code := range []string{"region-a", "region-b"} {
		if err := st.CreateRegion(&model.Region{ID: code, Code: code, Name: code}); err != nil {
			t.Fatal(err)
		}
	}
	queries := &fakeAgentStatQueries{replies: map[string]statReply{"vepfs:/|/tmp/1.txt": {body: statFile}}}
	srv := &Server{Store: st, fsStatCache: newFsStatCache(), AgentStatQueries: queries}
	srv.workerOperationsFactory = func(*model.Worker) workerOperations { return worker }
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "tester"})

	for i := 0; i < 3; i++ {
		out, err := srv.humaFsStat(ctx, &fsStatInput{FS: "vepfs:/tmp/1.txt", Region: "region-b"})
		if err != nil {
			t.Fatalf("probe %d: %v", i, err)
		}
		if !out.Body.Exists || out.Body.IsDir == nil || *out.Body.IsDir {
			t.Fatalf("probe %d body = %+v", i, out.Body)
		}
	}
	if len(queries.calls) != 1 {
		t.Fatalf("worker stat calls = %d, want 1 (cache served the repeats): %v", len(queries.calls), queries.calls)
	}
}
