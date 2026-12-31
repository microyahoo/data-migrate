package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func mustCreateRemote(t *testing.T, st store.Store, r *model.Remote) {
	t.Helper()
	if err := st.CreateRemote(r); err != nil {
		t.Fatal(err)
	}
}

// waitRemoteSyncDone blocks until the background config push for remoteID is no
// longer marked running. Creating a remote starts that push asynchronously and
// leaves Sync.Status=running, and UpdateRemote/DeleteRemote refuse to touch a
// remote that is still syncing (409 "远端正在同步"). Tests that create a remote
// over HTTP and immediately update it must wait, otherwise they fail whenever the
// background goroutine loses the race.
func waitRemoteSyncDone(t *testing.T, st store.Store, remoteID string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		cur, ok := st.GetRemote(remoteID)
		if !ok || !cur.Sync.Running(time.Now()) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("remote %s sync still running after 2s", remoteID)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRemoteVisibleTo(t *testing.T) {
	restricted := &model.Remote{AllowedUsers: []string{"alice", "bob"}}
	open := &model.Remote{}

	cases := []struct {
		name string
		user *auth.User
		rem  *model.Remote
		want bool
	}{
		{"nil user is fail-closed", nil, restricted, false},
		{"nil user cannot see open remote either", nil, open, false},
		{"admin bypasses whitelist", &auth.User{Username: "root", IsAdmin: true}, restricted, true},
		{"open remote visible to anyone", &auth.User{Username: "carol"}, open, true},
		{"whitelisted user visible", &auth.User{Username: "alice"}, restricted, true},
		{"non-whitelisted user hidden", &auth.User{Username: "carol"}, restricted, false},
		{"match is case-insensitive on both sides", &auth.User{Username: "Alice"}, restricted, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := remoteVisibleTo(tc.user, tc.rem); got != tc.want {
				t.Fatalf("remoteVisibleTo(%v, %v) = %v, want %v", tc.user, tc.rem, got, tc.want)
			}
		})
	}
}

func TestNormalizeAllowedUsers(t *testing.T) {
	got, err := normalizeAllowedUsers([]string{" Alice ", "alice", "", "Bob", "bob"})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"alice", "bob"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("normalize = %#v, want %#v", got, want)
	}
	if got, err := normalizeAllowedUsers(nil); err != nil || got != nil {
		t.Fatalf("normalize(nil) = %#v, %v", got, err)
	}
	if _, err := normalizeAllowedUsers([]string{"a b"}); err == nil {
		t.Fatal("whitespace inside a username must be rejected")
	}
}

func TestListRemotesFilteredForNonAdmin(t *testing.T) {
	st := store.NewMemory()
	mustCreateRemote(t, st, &model.Remote{ID: "r-public", Name: "public", Type: "s3", Params: map[string]string{"dm_region": "idc"}})
	mustCreateRemote(t, st, &model.Remote{ID: "r-team", Name: "team", Type: "s3", Params: map[string]string{"dm_region": "idc"}, AllowedUsers: []string{"alice"}})
	mustCreateRemote(t, st, &model.Remote{ID: "r-other", Name: "other", Type: "s3", Params: map[string]string{"dm_region": "idc"}, AllowedUsers: []string{"bob"}})
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	list := func(user *auth.User) remoteListResponse {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/remotes?page=1&size=10", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var out remoteListResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	alice := list(&auth.User{Username: "alice"})
	if alice.Total != 2 || len(alice.Items) != 2 {
		t.Fatalf("alice list = total %d items %#v", alice.Total, alice.Items)
	}
	names := map[string]bool{}
	for _, item := range alice.Items {
		names[item.Name] = true
		if item.AllowedUsers != nil {
			t.Fatalf("non-admin response leaked allowed_users: %#v", item.AllowedUsers)
		}
	}
	if !names["public"] || !names["team"] || names["other"] {
		t.Fatalf("alice visible names = %#v", names)
	}

	admin := list(&auth.User{Username: "root", IsAdmin: true})
	if admin.Total != 3 || len(admin.Items) != 3 {
		t.Fatalf("admin list = total %d items %#v", admin.Total, admin.Items)
	}
	adminOther := false
	for _, item := range admin.Items {
		if item.Name == "public" {
			// 无白名单的远端是「留空 = 全部用户」语义，必须序列化为 [] 而非
			// null（否则前端列表显示「—」而不是「全部用户」）。
			if item.AllowedUsers == nil {
				t.Fatalf("admin response must serialize empty whitelist as []")
			}
		}
		if item.Name == "other" {
			adminOther = true
			if !reflect.DeepEqual(item.AllowedUsers, []string{"bob"}) {
				t.Fatalf("admin response lost allowed_users: %#v", item.AllowedUsers)
			}
		}
	}
	if !adminOther {
		t.Fatal("admin should see the restricted remote")
	}
}

func TestCreateRemoteWithEmptyAllowedUsersSerializesArray(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	req := httptest.NewRequest(http.MethodPost, "/api/remotes", bytes.NewBufferString(
		`{"name":"open-box","type":"s3","params":{"dm_region":"aliyun"},"allowed_users":[]}`))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", rec.Code, rec.Body.String())
	}
	var created struct {
		Remote model.Remote `json:"remote"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	// 留空 = 全部用户：管理员拿到的响应必须序列化为 []，前端才能显示「全部用户」。
	if created.Remote.AllowedUsers == nil {
		t.Fatalf("create response must serialize empty whitelist as [], got: %s", rec.Body.String())
	}
	if len(created.Remote.AllowedUsers) != 0 {
		t.Fatalf("create with [] must keep whitelist empty: %#v", created.Remote.AllowedUsers)
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"allowed_users":[]`)) {
		t.Fatalf("create response must contain literal [] for allowed_users, got: %s", rec.Body.String())
	}
}

func TestGetRemoteForbiddenForNonAdmin(t *testing.T) {
	st := store.NewMemory()
	mustCreateRemote(t, st, &model.Remote{ID: "r-other", Name: "other", Type: "s3", Params: map[string]string{"dm_region": "idc"}, AllowedUsers: []string{"bob"}})
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	get := func(user *auth.User) int {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/remotes/r-other", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, req)
		return rec.Code
	}
	if code := get(&auth.User{Username: "alice"}); code != http.StatusForbidden {
		t.Fatalf("non-admin get status=%d, want 403", code)
	}
	if code := get(&auth.User{Username: "bob"}); code != http.StatusOK {
		t.Fatalf("whitelisted get status=%d, want 200", code)
	}
	if code := get(&auth.User{Username: "root", IsAdmin: true}); code != http.StatusOK {
		t.Fatalf("admin get status=%d, want 200", code)
	}

	missing := httptest.NewRequest(http.MethodGet, "/api/remotes/does-not-exist", nil)
	missing = missing.WithContext(auth.WithUser(missing.Context(), &auth.User{Username: "alice"}))
	missingRec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(missingRec, missing)
	if missingRec.Code != http.StatusNotFound {
		t.Fatalf("missing get status=%d, want 404", missingRec.Code)
	}
}

func TestCreateAndUpdateRemoteAllowedUsers(t *testing.T) {
	st := store.NewMemory()
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	create := httptest.NewRequest(http.MethodPost, "/api/remotes", bytes.NewBufferString(
		`{"name":"team-box","type":"s3","params":{"dm_region":"aliyun"},"allowed_users":[" Alice ","alice","Bob"]}`))
	create = create.WithContext(auth.WithUser(create.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	createRec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(createRec, create)
	if createRec.Code != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", createRec.Code, createRec.Body.String())
	}
	var created struct {
		Remote model.Remote `json:"remote"`
	}
	if err := json.Unmarshal(createRec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if want := []string{"alice", "bob"}; !reflect.DeepEqual(created.Remote.AllowedUsers, want) {
		t.Fatalf("created allowed_users = %#v, want %#v", created.Remote.AllowedUsers, want)
	}
	// Creating a remote starts an async config push; updates are rejected with
	// 409 until it finishes.
	waitRemoteSyncDone(t, st, created.Remote.ID)

	update := func(body string) (model.Remote, string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPut, "/api/remotes/"+created.Remote.ID, bytes.NewBufferString(body))
		req.SetPathValue("id", created.Remote.ID)
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("update status=%d body=%s", rec.Code, rec.Body.String())
		}
		var out struct {
			Remote model.Remote `json:"remote"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		// A successful update kicks off another async config push, so wait
		// before the next update, which would otherwise get a 409.
		waitRemoteSyncDone(t, st, created.Remote.ID)
		return out.Remote, rec.Body.String()
	}

	// 未传 allowed_users：保留原值。
	kept, _ := update(`{"name":"team-box"}`)
	if !reflect.DeepEqual(kept.AllowedUsers, []string{"alice", "bob"}) {
		t.Fatalf("update without allowed_users should preserve: %#v", kept.AllowedUsers)
	}
	// 显式空数组：清空白名单。响应必须序列化为 []（而非 null），
	// 否则管理员列表会把「留空」显示成「—」而不是「全部用户」。
	cleared, clearedBody := update(`{"allowed_users":[]}`)
	if !reflect.DeepEqual(cleared.AllowedUsers, []string{}) {
		t.Fatalf("update with [] should clear whitelist to []: %#v", cleared.AllowedUsers)
	}
	if !bytes.Contains([]byte(clearedBody), []byte(`"allowed_users":[]`)) {
		t.Fatalf("cleared response must serialize allowed_users as []; got: %s", clearedBody)
	}
	// 含空白用户名：400。先等上一次 update 触发的后台同步结束，否则这里会
	// 先命中 409（同步中）而不是期望的 400。
	waitRemoteSyncDone(t, st, created.Remote.ID)
	bad := httptest.NewRequest(http.MethodPut, "/api/remotes/"+created.Remote.ID, bytes.NewBufferString(`{"allowed_users":["a b"]}`))
	bad.SetPathValue("id", created.Remote.ID)
	bad = bad.WithContext(auth.WithUser(bad.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	badRec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(badRec, bad)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("whitespace username update status=%d body=%s", badRec.Code, badRec.Body.String())
	}
}

func TestCreateTaskRejectsRestrictedRemote(t *testing.T) {
	st := store.NewMemory()
	mustCreateRemote(t, st, &model.Remote{ID: "r-src", Name: "restricted", Type: "s3", Params: map[string]string{"dm_region": "idc"}, AllowedUsers: []string{"bob"}})
	mustCreateRemote(t, st, &model.Remote{ID: "r-dst", Name: "public", Type: "s3", Params: map[string]string{"dm_region": "idc"}})
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	create := func(user *auth.User, sourceFS string) int {
		t.Helper()
		payload, _ := json.Marshal(map[string]any{"name": "t", "source_fs": sourceFS, "destination_fs": "public:/y"})
		req := httptest.NewRequest(http.MethodPost, "/api/tasks/sync", bytes.NewReader(payload))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, req)
		return rec.Code
	}

	// restricted 是无 root 的 s3 远端，"/x" 是裸桶名，会被源范围守卫 400 拦截；
	// 这里测的是访问控制，用桶内前缀路径避开守卫。
	if code := create(&auth.User{Username: "alice"}, "restricted:shared/data"); code != http.StatusForbidden {
		t.Fatalf("non-whitelisted user status=%d, want 403", code)
	}
	if code := create(&auth.User{Username: "bob"}, "restricted:shared/data"); code != http.StatusCreated {
		t.Fatalf("whitelisted user status=%d, want 201", code)
	}
	if code := create(&auth.User{Username: "root", IsAdmin: true}, "restricted:shared/data"); code != http.StatusCreated {
		t.Fatalf("admin status=%d, want 201", code)
	}
	// bare 路径与未知 remote 名透传（防探测后续再统一，见 validateRemoteAccess TODO）。
	if code := create(&auth.User{Username: "alice"}, "/tmp/bare"); code != http.StatusCreated {
		t.Fatalf("bare path status=%d, want 201", code)
	}
	if code := create(&auth.User{Username: "alice"}, "ghost-remote:/x"); code != http.StatusCreated {
		t.Fatalf("unknown remote status=%d, want 201 (pass-through)", code)
	}
}

func TestFsListEndpointsRejectRestrictedRemote(t *testing.T) {
	st := store.NewMemory()
	mustCreateRemote(t, st, &model.Remote{ID: "r-src", Name: "restricted", Type: "s3", Params: map[string]string{"dm_region": "aliyun"}, AllowedUsers: []string{"bob"}})
	mustCreateRemote(t, st, &model.Remote{ID: "r-dst", Name: "public", Type: "s3", Params: map[string]string{"dm_region": "aliyun"}})
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	call := func(user *auth.User, fs string) int {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/fs/list-dirs?fs="+fs+"&region=aliyun", nil)
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rec := httptest.NewRecorder()
		srv.Routes().ServeHTTP(rec, req)
		return rec.Code
	}

	if code := call(&auth.User{Username: "alice"}, "restricted:"); code != http.StatusForbidden {
		t.Fatalf("restricted remote status=%d, want 403", code)
	}
	// 受权用户与未知 remote 名不在这里拦截（之后会因无工作节点而 503）。
	if code := call(&auth.User{Username: "bob"}, "restricted:"); code == http.StatusForbidden {
		t.Fatalf("whitelisted user status=%d, want non-403", code)
	}
	if code := call(&auth.User{Username: "alice"}, "ghost-remote:"); code == http.StatusForbidden {
		t.Fatalf("unknown remote status=%d, want non-403 (pass-through)", code)
	}
	if code := call(&auth.User{Username: "alice"}, "/tmp"); code == http.StatusForbidden {
		t.Fatalf("bare path status=%d, want non-403", code)
	}
}

func TestUploadPathsFileRejectsRestrictedRemoteSource(t *testing.T) {
	st := store.NewMemory()
	mustCreateRemote(t, st, &model.Remote{ID: "r-src", Name: "restricted", Type: "s3", Params: map[string]string{"dm_region": "idc"}, AllowedUsers: []string{"bob"}})
	task := &model.Task{ID: "task-manifest", Owner: "alice", Name: "manifest", SourceFS: "public:/src", DestinationFS: "public:/dst", FilterType: model.FilterFileList, ManifestMode: true}
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	req := httptest.NewRequest(http.MethodPost, "/api/tasks/task-manifest/paths-file",
		bytes.NewBufferString("list_type=file_list&source_fs=restricted%3A%2Flist.txt"))
	req.SetPathValue("id", task.ID)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status=%d body=%s, want 403", rec.Code, rec.Body.String())
	}
}

// A non-admin has no notion of an empty whitelist, so the field must be absent
// rather than null: "null" claims a value where there is none, and the frontend
// already renders an absent field as its "not visible to you" state.
func TestNonAdminRemoteResponseOmitsAllowedUsers(t *testing.T) {
	st := store.NewMemory()
	mustCreateRemote(t, st, &model.Remote{
		ID: "r-open", Name: "open", Type: "s3", Params: map[string]string{"dm_region": "idc"},
		AllowedUsers: []string{"alice"},
	})
	srv := NewServer(st, scheduler.New(st), nil, nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/api/remotes?page=1&size=10", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice"}))
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if strings.Contains(body, "allowed_users") {
		t.Fatalf("non-admin response must omit allowed_users entirely, got: %s", body)
	}
	if strings.Contains(body, "access_key") {
		t.Fatalf("non-admin response leaked credentials: %s", body)
	}
}
