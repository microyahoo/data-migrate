package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func newLandingTargetTestServer(t *testing.T) (*Server, *store.Memory) {
	t.Helper()
	st := store.NewMemory()
	for _, remote := range []*model.Remote{
		{ID: "src-local", Name: "src-local", Type: "local", Params: map[string]string{dmRegionParamKey: "tencent", "root": "/mnt/src"}, MountPoints: []string{"/mnt/src"}},
		{ID: "src-s3", Name: "src-s3", Type: "s3", Params: map[string]string{dmRegionParamKey: "volcengine"}},
		{ID: "archive", Name: "archive", Type: "s3", Params: map[string]string{dmRegionParamKey: "idc", "endpoint": "http://s3.example"}},
		{ID: "other", Name: "other", Type: "s3", Params: map[string]string{dmRegionParamKey: "idc"}},
		{ID: "archive-2", Name: "archive-2", Type: "s3", Params: map[string]string{dmRegionParamKey: "idc"}},
	} {
		if err := st.CreateRemote(remote); err != nil {
			t.Fatal(err)
		}
	}
	return NewServer(st, scheduler.New(st), nil, nil, nil), st
}

func landingTargetReq(method, path string, body string, admin bool) *http.Request {
	var reader *bytes.Reader
	if body == "" {
		reader = bytes.NewReader(nil)
	} else {
		reader = bytes.NewReader([]byte(body))
	}
	req := httptest.NewRequest(method, path, reader)
	user := &auth.User{Username: "alice", IsAdmin: admin}
	return req.WithContext(auth.WithUser(req.Context(), user))
}

func callLandingTarget(t *testing.T, srv *Server, method, path, body string, admin bool) *httptest.ResponseRecorder {
	t.Helper()
	req := landingTargetReq(method, path, body, admin)
	// ServeMux sets these path values in production; direct handler invocation
	// needs them explicitly for path-value handlers.
	segments := strings.Split(strings.Trim(path, "/"), "/")
	if len(segments) >= 4 && segments[0] == "api" && segments[1] == "regions" {
		req.SetPathValue("code", segments[2])
		if len(segments) >= 4 && segments[3] == "landing-target" {
			req.SetPathValue("id", "builtin:"+segments[2])
		}
	}
	rec := httptest.NewRecorder()
	switch {
	case method == http.MethodPut && strings.HasSuffix(path, "/landing-target"):
		srv.handleSetRegionLandingTarget(rec, req)
	case method == http.MethodDelete && strings.HasSuffix(path, "/landing-target"):
		srv.handleClearRegionLandingTarget(rec, req)
	default:
		srv.Routes().ServeHTTP(rec, req)
	}
	return rec
}

func TestRegionLandingTargetBindings(t *testing.T) {
	srv, st := newLandingTargetTestServer(t)

	// One remote + bucket can be bound to several source regions.
	for _, code := range []string{"tencent", "volcengine", "aliyun"} {
		body := `{"remote_id":"archive","bucket":"cfs-archive"}`
		if code == "volcengine" {
			// Omitting bucket reuses the target remote's stored dm_landing_bucket.
			body = `{"remote_id":"archive"}`
		}
		rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/"+code+"/landing-target", body, true)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("bind %s status=%d body=%s", code, rec.Code, rec.Body.String())
		}
	}
	archive, _ := st.GetRemote("archive")
	if archive.Params[dmLandingBucketParamKey] != "cfs-archive" {
		t.Fatalf("bucket param = %q", archive.Params[dmLandingBucketParamKey])
	}
	if got := landingSourceRegionsOf(archive); len(got) != 3 {
		t.Fatalf("source regions = %#v", got)
	}
	// The remote's own region is untouched; a source region is not its owner.
	if archive.Params[dmRegionParamKey] != "idc" {
		t.Fatalf("remote ownership region changed: %q", archive.Params[dmRegionParamKey])
	}
	for _, code := range []string{"tencent", "volcengine", "aliyun"} {
		target, ok := landingTargetsInCatalog(srv.newRemoteCatalog())[code]
		if !ok || target.RemoteName != "archive" || target.Bucket != "cfs-archive" {
			t.Fatalf("region %s target = %#v", code, target)
		}
	}

	// Moving a source region to another remote removes the old binding.
	rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/tencent/landing-target",
		`{"remote_id":"archive-2","bucket":"other-archive"}`, true)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("move status=%d body=%s", rec.Code, rec.Body.String())
	}
	archive, _ = st.GetRemote("archive")
	if landingSourceRegionsContains(archive, "tencent") {
		t.Fatalf("old binding was not removed: %#v", landingSourceRegionsOf(archive))
	}
	if !landingSourceRegionsContains(archive, "volcengine") || !landingSourceRegionsContains(archive, "aliyun") {
		t.Fatalf("other bindings were lost: %#v", landingSourceRegionsOf(archive))
	}

	// Clearing removes only the source binding, retaining the remote bucket.
	rec = callLandingTarget(t, srv, http.MethodDelete, "/api/regions/tencent/landing-target", "", true)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("clear status=%d body=%s", rec.Code, rec.Body.String())
	}
	archive2, _ := st.GetRemote("archive-2")
	if landingSourceRegionsContains(archive2, "tencent") {
		t.Fatalf("binding survived clear: %#v", landingSourceRegionsOf(archive2))
	}
	if landingBucketOf(archive2) != "other-archive" {
		t.Fatalf("clear removed the bucket: %q", landingBucketOf(archive2))
	}
}

func TestRegionLandingTargetValidation(t *testing.T) {
	srv, _ := newLandingTargetTestServer(t)
	cases := []struct {
		name string
		body string
		want int
	}{
		{"non-s3 remote", `{"remote_id":"src-local","bucket":"b"}`, http.StatusBadRequest},
		{"empty bucket", `{"remote_id":"archive","bucket":" "}`, http.StatusBadRequest},
		{"bucket with slash", `{"remote_id":"archive","bucket":"a/b"}`, http.StatusBadRequest},
		{"missing remote", `{"remote_id":"nope","bucket":"b"}`, http.StatusNotFound},
		{"missing remote id", `{"bucket":"b"}`, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/tencent/landing-target", tc.body, true)
			if rec.Code != tc.want {
				t.Fatalf("status=%d want=%d body=%s", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/tencent/landing-target", `{"remote_id":"archive","bucket":"b"}`, false); rec.Code != http.StatusForbidden {
		t.Fatalf("non-admin status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/nope/landing-target", `{"remote_id":"archive","bucket":"b"}`, true); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown region status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestRegionLandingTargetRemoteEditPreservesBinding(t *testing.T) {
	srv, st := newLandingTargetTestServer(t)
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/tencent/landing-target", `{"remote_id":"archive","bucket":"cfs-archive"}`, true); rec.Code != http.StatusNoContent {
		t.Fatalf("bind status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Remote edit submits params without the server-managed keys (and a forged
	// copy): stored binding must win.
	body := `{"name":"archive","type":"s3","params":{"dm_region":"idc","endpoint":"http://s3.example","dm_landing_bucket":"forged","dm_landing_source_regions":"tencent,volcengine"}}`
	rec := callLandingTarget(t, srv, http.MethodPut, "/api/remotes/archive", body, true)
	if rec.Code != http.StatusOK {
		t.Fatalf("update status=%d body=%s", rec.Code, rec.Body.String())
	}
	archive, _ := st.GetRemote("archive")
	if landingBucketOf(archive) != "cfs-archive" {
		t.Fatalf("forged bucket accepted: %q", landingBucketOf(archive))
	}
	if got := landingSourceRegionsOf(archive); len(got) != 1 || got[0] != "tencent" {
		t.Fatalf("forged bindings accepted: %#v", got)
	}
	waitRemoteSyncDone(t, st, "archive")
	// Changing a referenced remote to a non-s3 type is rejected.
	rec = callLandingTarget(t, srv, http.MethodPut, "/api/remotes/archive", `{"name":"archive","type":"local","params":{"dm_region":"idc"},"mount_points":["/data"]}`, true)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "default landing target") {
		t.Fatalf("non-s3 update status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestLandingDefaultDestinationResolution(t *testing.T) {
	srv, _ := newLandingTargetTestServer(t)
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/volcengine/landing-target", `{"remote_id":"archive","bucket":"cfs-archive"}`, true); rec.Code != http.StatusNoContent {
		t.Fatalf("bind status=%d body=%s", rec.Code, rec.Body.String())
	}
	resolved, aerr := srv.resolveLandingDefaultDestinationInCatalog(srv.newRemoteCatalog(), "src-s3:", "task_123")
	if aerr != nil {
		t.Fatalf("resolve error: %v", aerr)
	}
	if want := "archive:cfs-archive/volcengine/task_123"; resolved != want {
		t.Fatalf("resolved = %q, want %q", resolved, want)
	}
	if _, aerr := srv.resolveLandingDefaultDestinationInCatalog(srv.newRemoteCatalog(), "src-s3:", "task_x"); aerr != nil {
		t.Fatalf("unexpected resolve error for another task: %#v", aerr)
	}
	if _, aerr := srv.resolveLandingDefaultDestinationInCatalog(srv.newRemoteCatalog(), "src-s3", "task_x"); aerr == nil {
		t.Fatal("a source without remote prefix must not resolve a default")
	}
}

func TestCreateLandingWithDefaultDestination(t *testing.T) {
	srv, st := newLandingTargetTestServer(t)
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/volcengine/landing-target", `{"remote_id":"archive","bucket":"cfs-archive"}`, true); rec.Code != http.StatusNoContent {
		t.Fatalf("bind status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := []byte(`{"name":"landing-default","source_fs":"src-s3:datasets/2026","filter_type":"file_list","filter_paths":["a.bin"]}`)
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/landing", bytes.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", rec.Code, rec.Body.String())
	}
	var created model.Task
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	want := "archive:cfs-archive/volcengine/" + created.ID
	if created.DestinationFS != want {
		t.Fatalf("destination_fs = %q, want %q", created.DestinationFS, want)
	}
	stored, ok := st.GetTask(created.ID)
	if !ok || stored.DestinationFS != want {
		t.Fatalf("stored destination = %#v", stored)
	}
}

func TestCreateLandingDefaultDestinationFailures(t *testing.T) {
	srv, _ := newLandingTargetTestServer(t)
	// No binding configured: landing must require destination_fs explicitly.
	body := []byte(`{"name":"landing-no-default","source_fs":"src-s3:datasets/2026","filter_type":"file_list","filter_paths":["a.bin"]}`)
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/landing", bytes.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "未配置") {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	// A source remote without dm_region cannot resolve a default either.
	if err := srv.Store.CreateRemote(&model.Remote{ID: "no-region", Name: "no-region", Type: "local"}); err != nil {
		t.Fatal(err)
	}
	body = []byte(`{"name":"landing-no-region","source_fs":"no-region:/data","filter_type":"file_list","filter_paths":["a.bin"]}`)
	req = httptest.NewRequest(http.MethodPost, "/api/tasks/landing", bytes.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "未配置区域") {
		t.Fatalf("source without region status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Explicit destination keeps existing behaviour and is not prefixed.
	body = []byte(`{"name":"landing-explicit","source_fs":"src-s3:datasets/2026","destination_fs":"other:explicit","filter_type":"file_list","filter_paths":["a.bin"]}`)
	req = httptest.NewRequest(http.MethodPost, "/api/tasks/landing", bytes.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec = httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("explicit create status=%d body=%s", rec.Code, rec.Body.String())
	}
	var created model.Task
	_ = json.Unmarshal(rec.Body.Bytes(), &created)
	if created.DestinationFS != "other:explicit" {
		t.Fatalf("explicit destination changed: %q", created.DestinationFS)
	}
}

func TestRegionLandingTargetVisibleOnlyToAdmin(t *testing.T) {
	srv, _ := newLandingTargetTestServer(t)
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/volcengine/landing-target", `{"remote_id":"archive","bucket":"cfs-archive"}`, true); rec.Code != http.StatusNoContent {
		t.Fatalf("bind status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Admin sees the target; non-admin gets no landing_target field.
	adminReq := httptest.NewRequest(http.MethodGet, "/api/regions", nil)
	adminReq = adminReq.WithContext(auth.WithUser(adminReq.Context(), &auth.User{Username: "root", IsAdmin: true}))
	adminRec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(adminRec, adminReq)
	var adminList regionListResponse
	if err := json.Unmarshal(adminRec.Body.Bytes(), &adminList); err != nil {
		t.Fatal(err)
	}
	foundTarget := false
	for _, item := range adminList.Items {
		if item.Code != "volcengine" {
			continue
		}
		if item.LandingTarget == nil || item.LandingTarget.RemoteID != "archive" ||
			item.LandingTarget.RemoteName != "archive" || item.LandingTarget.Bucket != "cfs-archive" {
			t.Fatalf("admin volcengine landing_target = %#v", item.LandingTarget)
		}
		foundTarget = true
	}
	if !foundTarget {
		t.Fatalf("admin region list missing volcengine: %s", adminRec.Body.String())
	}
	userReq := httptest.NewRequest(http.MethodGet, "/api/regions", nil)
	userReq = userReq.WithContext(auth.WithUser(userReq.Context(), &auth.User{Username: "alice"}))
	userRec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(userRec, userReq)
	if strings.Contains(userRec.Body.String(), `"landing_target"`) {
		t.Fatalf("non-admin region list leaked landing_target: %s", userRec.Body.String())
	}
	// The remote list likewise hides server-managed landing params.
	req := httptest.NewRequest(http.MethodGet, "/api/remotes?page=1&size=100", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if strings.Contains(rec.Body.String(), "dm_landing_") || strings.Contains(rec.Body.String(), "cfs-archive") {
		t.Fatalf("non-admin remote list leaked landing target: %s", rec.Body.String())
	}
}

func TestCreateRemoteIgnoresLandingTargetParams(t *testing.T) {
	srv, st := newLandingTargetTestServer(t)
	body := `{"name":"forged","type":"s3","params":{"dm_region":"idc","dm_landing_bucket":"bucket-a","dm_landing_source_regions":"tencent"}}`
	rec := callLandingTarget(t, srv, http.MethodPost, "/api/remotes", body, true)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", rec.Code, rec.Body.String())
	}
	remote, ok := st.GetRemoteByName("forged")
	if !ok {
		t.Fatal("created remote missing")
	}
	if _, found := remote.Params[dmLandingBucketParamKey]; found {
		t.Fatalf("create accepted forged bucket: %#v", remote.Params)
	}
	if _, found := remote.Params[dmLandingSourceRegionsParamKey]; found {
		t.Fatalf("create accepted forged source regions: %#v", remote.Params)
	}
}

func TestDeleteCustomRegionClearsLandingBinding(t *testing.T) {
	srv, st := newLandingTargetTestServer(t)
	if err := st.CreateRegion(&model.Region{ID: "region-custom", Code: "custom_a", Name: "自定义 A"}); err != nil {
		t.Fatal(err)
	}
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/custom_a/landing-target", `{"remote_id":"archive","bucket":"cfs-archive"}`, true); rec.Code != http.StatusNoContent {
		t.Fatalf("bind status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, adminRegionRequest(http.MethodDelete, "/api/regions/region-custom", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("delete status=%d body=%s", rec.Code, rec.Body.String())
	}
	archive, _ := st.GetRemote("archive")
	if landingSourceRegionsContains(archive, "custom_a") {
		t.Fatalf("deleted region binding survived: %#v", landingSourceRegionsOf(archive))
	}
	if landingBucketOf(archive) != "cfs-archive" {
		t.Fatalf("bucket was removed with binding: %q", landingBucketOf(archive))
	}
}

// A non-admin whose IAM role grants dataflux_landing:Create can create a
// landing task without the old handler-level admin gate. The source and the
// target remote still go through the normal remote access checks.
func TestNonAdminCanCreateLandingWithDefaultDestination(t *testing.T) {
	srv, st := newLandingTargetTestServer(t)
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/volcengine/landing-target", `{"remote_id":"archive","bucket":"cfs-archive"}`, true); rec.Code != http.StatusNoContent {
		t.Fatalf("bind status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := []byte(`{"name":"landing-by-ordinary-user","source_fs":"src-s3:datasets/2026","filter_type":"file_list","filter_paths":["a.bin"],"is_public":false}`)
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/landing", bytes.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Provider: "iam", Subject: "openapi", Username: "openapi"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("non-admin landing create status=%d body=%s", rec.Code, rec.Body.String())
	}
	var created model.Task
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	want := "archive:cfs-archive/volcengine/" + created.ID
	if created.DestinationFS != want {
		t.Fatalf("destination_fs = %q, want %q", created.DestinationFS, want)
	}
	if created.Owner != "iam:openapi" {
		t.Fatalf("owner = %q, want iam:openapi", created.Owner)
	}
	if stored, ok := st.GetTask(created.ID); !ok || stored.TaskType != model.TaskTypeLanding {
		t.Fatalf("stored landing task = %#v, ok=%v", stored, ok)
	}

	// The creator can read and publish their own landing task, and another
	// ordinary user then sees it read-only.
	creator := &auth.User{Provider: "iam", Subject: "openapi", Username: "openapi"}
	if err := setTaskVisibility(t, srv, creator, created.ID, true); err != nil {
		t.Fatalf("owner could not publish landing task: %v", err)
	}
	visitor := &auth.User{Provider: "iam", Subject: "reader", Username: "reader"}
	detail, err := srv.humaGetTask(visibilityContext(visitor), &getTaskInput{ID: created.ID})
	if err != nil {
		t.Fatalf("ordinary reader could not read public landing task: %v", err)
	}
	if !detail.Body.ReadOnly {
		t.Fatal("public landing task was not read-only for another user")
	}
}

// The default archive remote may be restricted with allowed_users to a small
// set of accounts. An IAM-authorized creator who omits destination_fs does not
// name that remote: the admin chose it as the region's archive target, so the
// server resolves the path and only checks the mount point. Explicitly naming a
// restricted remote still requires the creator to be on its whitelist, and is
// never silently replaced by the default target.
func TestLandingDefaultDestinationWithRestrictedArchiveRemote(t *testing.T) {
	srv, st := newLandingTargetTestServer(t)
	archive, ok := st.GetRemote("archive")
	if !ok {
		t.Fatal("archive fixture missing")
	}
	archive.AllowedUsers = []string{"allowed"}
	if err := st.UpdateRemote(archive); err != nil {
		t.Fatal(err)
	}
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/volcengine/landing-target", `{"remote_id":"archive","bucket":"cfs-archive"}`, true); rec.Code != http.StatusNoContent {
		t.Fatalf("bind status=%d body=%s", rec.Code, rec.Body.String())
	}
	create := func(user *auth.User, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/tasks/landing", bytes.NewReader([]byte(body)))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, req)
		return rec
	}
	explicit := `{"name":"landing-explicit","source_fs":"src-s3:datasets/2026","destination_fs":"archive:cfs-archive/volcengine/task_x","filter_type":"file_list","filter_paths":["a.bin"]}`
	omitted := `{"name":"landing-default","source_fs":"src-s3:datasets/2026","filter_type":"file_list","filter_paths":["a.bin"]}`
	outsider := &auth.User{Provider: "iam", Subject: "outsider", Username: "outsider"}

	// Explicitly targeting the restricted archive remote is still forbidden.
	rec := create(outsider, explicit)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "无权使用远端") {
		t.Fatalf("explicit restricted landing create status=%d body=%s, want 403 remote access error", rec.Code, rec.Body.String())
	}
	if got := len(srv.visibleTasksForUser(outsider)); got != 0 {
		t.Fatalf("denied explicit landing create stored %d tasks for outsider", got)
	}

	// Omitting destination_fs uses the admin-configured archive target. The
	// creator's IAM Create action is sufficient; the archive remote whitelist
	// only limits who may pick that remote explicitly.
	rec = create(outsider, omitted)
	if rec.Code != http.StatusCreated {
		t.Fatalf("default-target landing create status=%d body=%s", rec.Code, rec.Body.String())
	}
	var created model.Task
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	want := "archive:cfs-archive/volcengine/" + created.ID
	if created.DestinationFS != want {
		t.Fatalf("resolved destination = %q, want %q", created.DestinationFS, want)
	}
	// Creation omitted destination_fs, so the server resolved the admin target
	// without checking the archive whitelist. That is a create-time exception
	// only. A re-run is a move that may delete a different set of source files
	// than the first run, so it re-validates the destination remote for the
	// current caller and returns 403 when the archive remote is restricted.
	_, scanErr := srv.humaScanTask(visibilityContext(outsider), &scanTaskInput{ID: created.ID})
	var scanAPIErr *apiError
	if !errors.As(scanErr, &scanAPIErr) || scanAPIErr.status != http.StatusForbidden || !strings.Contains(scanAPIErr.Message, "无权使用远端") {
		t.Fatalf("re-run of default-target landing task error = %v, want 403 remote access error", scanErr)
	}
	if got, _ := st.GetTask(created.ID); got.Status != model.TaskStatusPending {
		t.Fatalf("denied re-run changed task status to %s", got.Status)
	}
	// A creator who is allowed to use the archive remote can re-run the task.
	allowed := &auth.User{Provider: "iam", Subject: "allowed", Username: "allowed"}
	rec = create(allowed, omitted)
	if rec.Code != http.StatusCreated {
		t.Fatalf("allowed default-target landing create status=%d body=%s", rec.Code, rec.Body.String())
	}
	var allowedTask model.Task
	if err := json.Unmarshal(rec.Body.Bytes(), &allowedTask); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.humaScanTask(visibilityContext(allowed), &scanTaskInput{ID: allowedTask.ID}); err != nil {
		t.Fatalf("whitelisted owner could not re-run landing task: %v", err)
	}

	// A whitelisted creator can still target the archive remote explicitly.
	if rec := create(allowed, explicit); rec.Code != http.StatusCreated {
		t.Fatalf("whitelisted explicit landing create status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Admin bypasses allowed_users as before.
	if rec := create(&auth.User{Username: "root", IsAdmin: true}, omitted); rec.Code != http.StatusCreated {
		t.Fatalf("admin landing create status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func createLandingTaskForTest(t *testing.T, srv *Server, user *auth.User, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/landing", bytes.NewReader([]byte(body)))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	return rec
}

// destination_from_default is a display-only, per-read hint: it matches the
// stored destination against the region's current default binding and does not
// grant any re-run access. Re-running always validates the destination remote
// for the current caller (403 when denied), including after a binding change.
func TestLandingRerunRequiresDestinationAccessRegardlessOfDefaultBinding(t *testing.T) {
	srv, st := newLandingTargetTestServer(t)
	archive, _ := st.GetRemote("archive")
	archive.AllowedUsers = []string{"allowed"}
	if err := st.UpdateRemote(archive); err != nil {
		t.Fatal(err)
	}
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/volcengine/landing-target", `{"remote_id":"archive","bucket":"cfs-archive"}`, true); rec.Code != http.StatusNoContent {
		t.Fatalf("bind status=%d body=%s", rec.Code, rec.Body.String())
	}
	outsider := &auth.User{Provider: "iam", Subject: "outsider", Username: "outsider"}
	omitted := `{"name":"landing-default","source_fs":"src-s3:datasets/2026","filter_type":"file_list","filter_paths":["a.bin"]}`
	rec := createLandingTaskForTest(t, srv, outsider, omitted)
	if rec.Code != http.StatusCreated {
		t.Fatalf("default create status=%d body=%s", rec.Code, rec.Body.String())
	}
	var created struct {
		ID                     string `json:"id"`
		DestinationFS          string `json:"destination_fs"`
		DestinationFromDefault bool   `json:"destination_from_default"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if want := "archive:cfs-archive/volcengine/" + created.ID; created.DestinationFS != want {
		t.Fatalf("resolved destination = %q, want %q", created.DestinationFS, want)
	}
	// The response carries the derived display hint while the destination is
	// exactly what the current binding resolves.
	if !created.DestinationFromDefault {
		t.Fatal("default-resolved destination was not marked for display")
	}
	// Re-run is denied even though the binding still resolves to this exact
	// destination: the archive remote is restricted and landing re-runs may
	// delete different files, so no default-target exemption applies.
	_, err := srv.humaScanTask(visibilityContext(outsider), &scanTaskInput{ID: created.ID})
	var scanAPIErr *apiError
	if !errors.As(err, &scanAPIErr) || scanAPIErr.status != http.StatusForbidden || !strings.Contains(scanAPIErr.Message, "无权使用远端") {
		t.Fatalf("re-run before binding change error = %v, want 403 remote access error", err)
	}
	if stored, _ := st.GetTask(created.ID); stored.Status != model.TaskStatusPending {
		t.Fatalf("denied re-run changed task status to %s", stored.Status)
	}

	// Clearing the binding does not touch the stored task or its access rules.
	if rec := callLandingTarget(t, srv, http.MethodDelete, "/api/regions/volcengine/landing-target", "", true); rec.Code != http.StatusNoContent {
		t.Fatalf("clear status=%d body=%s", rec.Code, rec.Body.String())
	}
	stored, ok := st.GetTask(created.ID)
	if !ok || stored.DestinationFS != created.DestinationFS {
		t.Fatalf("clearing binding changed stored destination: %+v", stored)
	}
	if srv.landingDestinationFromDefault(srv.newRemoteCatalog(), stored) {
		t.Fatal("display hint stayed true after binding was cleared")
	}
	// GET detail/list views expose the derived flag; after clearing it is gone.
	detail, aerr := srv.humaGetTask(visibilityContext(outsider), &getTaskInput{ID: created.ID})
	if aerr != nil {
		t.Fatalf("get task after binding clear: %v", aerr)
	}
	if detail.Body.DestinationFromDefault {
		t.Fatal("task detail still advertised destination_from_default after binding was cleared")
	}
	_, err = srv.humaScanTask(visibilityContext(outsider), &scanTaskInput{ID: created.ID})
	if !errors.As(err, &scanAPIErr) || scanAPIErr.status != http.StatusForbidden || !strings.Contains(scanAPIErr.Message, "无权使用远端") {
		t.Fatalf("re-run after binding clear error = %v, want 403 remote access error", err)
	}
	// A new omitted creation now fails (no binding), telling the caller to name
	// a destination explicitly.
	if rec := createLandingTaskForTest(t, srv, outsider, strings.Replace(omitted, "landing-default", "landing-default-2", 1)); rec.Code != http.StatusBadRequest {
		t.Fatalf("omitted destination without binding status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Explicitly naming the restricted archive remote remains forbidden.
	explicit := `{"name":"landing-explicit","source_fs":"src-s3:datasets/2026","destination_fs":"archive:cfs-archive/volcengine/task_x","filter_type":"file_list","filter_paths":["a.bin"]}`
	rec = createLandingTaskForTest(t, srv, outsider, explicit)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("explicit restricted create status=%d body=%s", rec.Code, rec.Body.String())
	}
}

// Region availability is visible to all authenticated users as a boolean, while
// full target details stay admin-only. A bound remote with root or a path alias
// is unusable as a default target, so it is neither listed nor allowed to bind.
func TestLandingTargetAvailabilityAndRootAliasRestrictions(t *testing.T) {
	srv, st := newLandingTargetTestServer(t)
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/volcengine/landing-target", `{"remote_id":"archive","bucket":"cfs-archive"}`, true); rec.Code != http.StatusNoContent {
		t.Fatalf("bind status=%d body=%s", rec.Code, rec.Body.String())
	}
	req := httptest.NewRequest(http.MethodGet, "/api/regions", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	var list regionListResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &list)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"has_landing_target":true`) {
		t.Fatalf("region list without availability flag: %d %s", rec.Code, rec.Body.String())
	}
	for _, item := range list.Items {
		if item.Code == "volcengine" && !item.HasLandingTarget {
			t.Fatal("bound region missing has_landing_target=true")
		}
		if item.Code == "tencent" && item.HasLandingTarget {
			t.Fatal("unbound region reported has_landing_target=true")
		}
	}
	if strings.Contains(rec.Body.String(), `"landing_target":`) || strings.Contains(rec.Body.String(), "cfs-archive") {
		t.Fatalf("non-admin list leaked target details: %s", rec.Body.String())
	}

	// A remote with root or alias cannot be bound as the default target.
	for name, params := range map[string]map[string]string{
		"rooted":  {dmRegionParamKey: "idc", "root": "prefix"},
		"aliased": {dmRegionParamKey: "idc", model.PathDisplayParamKey: "/display", model.PathActualParamKey: "/actual"},
	} {
		remote := &model.Remote{ID: name, Name: name, Type: "s3", Params: params}
		if err := st.CreateRemote(remote); err != nil {
			t.Fatal(err)
		}
		rec := callLandingTarget(t, srv, http.MethodPut, "/api/regions/tencent/landing-target", `{"remote_id":"`+name+`","bucket":"b"}`, true)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "默认归档目标端") {
			t.Fatalf("bind %s status=%d body=%s", name, rec.Code, rec.Body.String())
		}
	}

	// A bound target cannot be edited to add root or alias while the binding
	// still exists; the error tells the admin to clear the binding first.
	updateBody := `{"name":"archive","type":"s3","params":{"dm_region":"idc","endpoint":"http://s3.example","root":"oops"}}`
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/remotes/archive", updateBody, true); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "default landing target") {
		t.Fatalf("bound remote root edit status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Clearing the binding lets the same edit succeed, and the broken/missing
	// binding no longer advertises availability.
	if rec := callLandingTarget(t, srv, http.MethodDelete, "/api/regions/volcengine/landing-target", "", true); rec.Code != http.StatusNoContent {
		t.Fatalf("clear status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := callLandingTarget(t, srv, http.MethodPut, "/api/remotes/archive", updateBody, true); rec.Code != http.StatusOK {
		t.Fatalf("root edit after clear status=%d body=%s", rec.Code, rec.Body.String())
	}
	// Simulate a legacy broken binding and ensure resolution fails closed.
	waitRemoteSyncDone(t, st, "archive")
	archive, _ := st.GetRemote("archive")
	setLandingSourceRegionsParam(archive, []string{"volcengine"})
	setLandingBucketParam(archive, "cfs-archive")
	if err := st.UpdateRemote(archive); err != nil {
		t.Fatal(err)
	}
	if _, _, err := landingTargetForRegionInCatalog(srv.newRemoteCatalog(), "volcengine"); err == nil || !strings.Contains(err.Error(), "root") {
		t.Fatalf("legacy rooted binding resolved: %v", err)
	}
	if has := landingTargetsInCatalog(srv.newRemoteCatalog())["volcengine"]; has != nil {
		t.Fatalf("broken binding advertised as available: %#v", has)
	}
}
