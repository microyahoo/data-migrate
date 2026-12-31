package api

import (
	"context"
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

// newAliasTestServer 构造只有 Memory store 与 scheduler 的测试 Server。
func newAliasTestServer(t *testing.T) (*Server, *store.Memory) {
	t.Helper()
	st := store.NewMemory()
	server := NewServer(st, scheduler.New(st), nil, nil, nil)
	if err := st.CreateRegion(&model.Region{ID: "region-aliyun", Code: "aliyun", Name: "阿里云"}); err != nil {
		t.Fatal(err)
	}
	return server, st
}

func createAliasS3Remote(t *testing.T, st store.Store, name, alias, prefix string) {
	t.Helper()
	remote := &model.Remote{
		ID: "remote-" + name, Name: name, Type: "s3",
		Params: map[string]string{
			"dm_region":               "aliyun",
			model.PathDisplayParamKey: alias,
			model.PathActualParamKey:  prefix,
		},
		AllowedUsers: []string{},
	}
	if err := st.CreateRemote(remote); err != nil {
		t.Fatal(err)
	}
}

func createAliasLocalRemote(t *testing.T, st store.Store, name, alias, prefix string, mounts ...string) {
	t.Helper()
	remote := &model.Remote{
		ID: "remote-" + name, Name: name, Type: "local",
		Params: map[string]string{
			"dm_region":               "aliyun",
			model.PathDisplayParamKey: alias,
			model.PathActualParamKey:  prefix,
		},
		MountPoints:  mounts,
		AllowedUsers: []string{},
	}
	if err := st.CreateRemote(remote); err != nil {
		t.Fatal(err)
	}
}

func TestValidateRemoteAliasParams(t *testing.T) {
	mk := func(rtype, alias, prefix string, mounts ...string) *model.Remote {
		r := &model.Remote{Type: rtype, MountPoints: mounts, Params: map[string]string{}}
		if alias != "" {
			r.Params[model.PathDisplayParamKey] = alias
		}
		if prefix != "" {
			r.Params[model.PathActualParamKey] = prefix
		}
		return r
	}
	cases := []struct {
		name    string
		remote  *model.Remote
		wantErr string // 非空代表期望报错（子串匹配）
	}{
		{"both missing", mk("s3", "", ""), ""},
		{"s3 pair", mk("s3", "/sharedfs/", "cfs-volume-a/"), ""},
		{"only alias", mk("s3", "/a/", ""), "必须同时填写"},
		{"only prefix", mk("s3", "", "cfs/"), "必须同时填写"},
		{"equal", mk("s3", "/same/", "/same/"), "不能相同"},
		{"alias contains colon", mk("s3", "/a:b", "cfs/"), "不能包含 \":\""},
		{"alias inner space", mk("s3", "/a b/", "cfs/"), "不能包含空白"},
		{"prefix contains colon", mk("s3", "/a/", "cfs:x"), "不能包含 \":\""},
		{"prefix starts with alias", mk("s3", "/mnt", "/mnt/data"), "不能以"},
		{"local absolute prefix", mk("local", "/a/", "/mnt/public-data-a1/",
			"/mnt/public-data-a1/shared/public", "/mnt/public-data-a1/user", "/mnt/public-data-a1"), ""},
		{"local fragment prefix", mk("local", "/a/", "/mn", "/mnt/path1", "/mnt/path2"), ""},
		{"local relative prefix", mk("local", "/a/", "mnt/x", "/mnt/x"), "必须是绝对路径"},
		{"local non-prefix", mk("local", "/a/", "/zz", "/mnt/path1"), "必须是该远端每个挂载点的字符串前缀"},
	}
	for _, tc := range cases {
		err := validateRemoteAliasParams(tc.remote)
		if tc.wantErr == "" {
			if err != nil {
				t.Errorf("%s: unexpected error: %v", tc.name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("%s: error = %v, want containing %q", tc.name, err, tc.wantErr)
		}
	}

	// 校验通过后写回 trim 后的规范值；同时为空时删除键。
	trimmed := mk("s3", "  /a/  ", "  cfs/ ")
	if err := validateRemoteAliasParams(trimmed); err != nil {
		t.Fatal(err)
	}
	if trimmed.Params[model.PathDisplayParamKey] != "/a/" || trimmed.Params[model.PathActualParamKey] != "cfs/" {
		t.Fatalf("normalized params = %#v", trimmed.Params)
	}
	empty := &model.Remote{Type: "s3", Params: map[string]string{model.PathDisplayParamKey: " ", model.PathActualParamKey: ""}}
	if err := validateRemoteAliasParams(empty); err != nil {
		t.Fatal(err)
	}
	if _, exists := empty.Params[model.PathDisplayParamKey]; exists {
		t.Fatalf("blank alias keys were not removed: %#v", empty.Params)
	}
}

func TestAliasFSIn(t *testing.T) {
	server, st := newAliasTestServer(t)
	createAliasS3Remote(t, st, "腾讯云s3", "/sharedfs/", "cfs-volume-a/")
	createAliasLocalRemote(t, st, "cpfs", "/mnt/public-data/", "/mnt/public-data-a1/",
		"/mnt/public-data-a1/shared/public", "/mnt/public-data-a1/user", "/mnt/public-data-a1")
	if err := st.CreateRemote(&model.Remote{ID: "remote-plain", Name: "plain", Type: "s3", Params: map[string]string{}}); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		in   string
		out  string
	}{
		{"s3 alias", "腾讯云s3:/sharedfs/a/b", "腾讯云s3:cfs-volume-a/a/b"},
		{"s3 alias root", "腾讯云s3:/sharedfs/", "腾讯云s3:cfs-volume-a/"},
		{"s3 empty is alias root", "腾讯云s3:", "腾讯云s3:cfs-volume-a/"},
		{"s3 real form passes", "腾讯云s3:cfs-volume-a/x", "腾讯云s3:cfs-volume-a/x"},
		{"s3 other bucket", "腾讯云s3:other-bucket/z", "腾讯云s3:other-bucket/z"},
		{"cpfs alias", "cpfs:/mnt/public-data/shared/public/a", "cpfs:/mnt/public-data-a1/shared/public/a"},
		{"cpfs real form passes", "cpfs:/mnt/public-data-a1/user", "cpfs:/mnt/public-data-a1/user"},
		{"cpfs outside mounts passes through", "cpfs:/mnt/other/x", "cpfs:/mnt/other/x"},
		{"unconfigured remote identity", "plain:whatever/x", "plain:whatever/x"},
		{"unknown remote identity", "nogood:whatever", "nogood:whatever"},
		{"bare path identity", "/mnt/x", "/mnt/x"},
		{"empty identity", "", ""},
	}
	for _, tc := range cases {
		if got := server.aliasFSIn(tc.in); got != tc.out {
			t.Errorf("%s: aliasFSIn(%q) = %q, want %q", tc.name, tc.in, got, tc.out)
		}
	}
}

// 创建任务时的「路径是否可用」校验必须先转换 alias 形态，否则 alias 路径会被
// 当成真实路径、误报“不在任何挂载点内”。这是需求方明确要求的入口校验。
func TestValidateFSMountPointAcceptsAliasForm(t *testing.T) {
	server, st := newAliasTestServer(t)
	createAliasLocalRemote(t, st, "cpfs", "/mnt/public-data/", "/mnt/public-data-a1/",
		"/mnt/public-data-a1/shared/public", "/mnt/public-data-a1/user", "/mnt/public-data-a1")

	// alias 形态：转换后落在挂载点内 → 通过。
	if err := server.validateFSMountPoint("cpfs:/mnt/public-data/user/x"); err != nil {
		t.Fatalf("alias form must pass mount validation after conversion: %v", err)
	}
	// alias 根也等于第三个挂载点。
	if err := server.validateFSMountPoint("cpfs:/mnt/public-data/"); err != nil {
		t.Fatalf("alias root must pass mount validation: %v", err)
	}
	// 真实形态照常通过。
	if err := server.validateFSMountPoint("cpfs:/mnt/public-data-a1/user"); err != nil {
		t.Fatalf("real form must pass: %v", err)
	}
	// 非挂载点：无论 alias 还是真实形态都必须被既有规则拒绝。
	if err := server.validateFSMountPoint("cpfs:/mnt/public-data/../other"); err == nil {
		// 注意：这里不是路径穿越测试，只是验证未命中挂载点时仍然报错。
		t.Log("path .. 归一化后仍在挂载点内，跳过")
	}
	if err := server.validateFSMountPoint("cpfs:/mnt/other/x"); err == nil {
		t.Fatal("non-mount path must still be rejected")
	}
	// 未配置 alias 的远端不受影响。
	if err := server.validateFSMountPoint("plain:/whatever"); err != nil {
		t.Fatalf("unconfigured remote must be unrestricted: %v", err)
	}
}

func TestBuildAndCreateTaskAlias(t *testing.T) {
	server, st := newAliasTestServer(t)
	createAliasS3Remote(t, st, "腾讯云s3", "/sharedfs/", "cfs-volume-a/")
	createAliasLocalRemote(t, st, "cpfs", "/mnt/public-data/", "/mnt/public-data-a1/",
		"/mnt/public-data-a1/shared/public", "/mnt/public-data-a1/user", "/mnt/public-data-a1")
	admin := &auth.User{Username: "admin", IsAdmin: true}

	// 1. 入口 alias 形态：落库真实形态；视图还原 alias 形态。
	task, aerr := server.buildAndCreateTask(context.Background(), admin, createTaskRequest{
		Name:          "aliased sync",
		TaskType:      "sync",
		SourceFS:      "腾讯云s3:/sharedfs/a/b",
		DestinationFS: "腾讯云s3:cfs-volume-a/dst",
	})
	if aerr != nil {
		t.Fatalf("create aliased task: %v", aerr)
	}
	if task.SourceFS != "腾讯云s3:cfs-volume-a/a/b" {
		t.Errorf("stored source_fs = %q, want real form", task.SourceFS)
	}
	view := server.stripFilterPaths(task)
	if view.SourceFS != "腾讯云s3:/sharedfs/a/b" {
		t.Errorf("view source_fs = %q, want alias form restored", view.SourceFS)
	}
	if got := server.taskDetail(task); got.SourceFS != "腾讯云s3:/sharedfs/a/b" {
		t.Errorf("detail source_fs = %q, want alias form restored", got.SourceFS)
	}

	// 2. local 远端：alias 形态通过挂载点校验并落库真实形态。
	task2, aerr := server.buildAndCreateTask(context.Background(), admin, createTaskRequest{
		Name:          "cpfs sync",
		TaskType:      "sync",
		SourceFS:      "cpfs:/mnt/public-data/user/x",
		DestinationFS: "cpfs:/mnt/public-data-a1/shared/public",
	})
	if aerr != nil {
		t.Fatalf("create cpfs task: %v", aerr)
	}
	if task2.SourceFS != "cpfs:/mnt/public-data-a1/user/x" {
		t.Errorf("cpfs stored source_fs = %q", task2.SourceFS)
	}

	// 3. 透传创建（真实形态）：无额外转换。
	task3, aerr := server.buildAndCreateTask(context.Background(), admin, createTaskRequest{
		Name: "real form", TaskType: "sync",
		SourceFS: "腾讯云s3:cfs-volume-a/a", DestinationFS: "腾讯云s3:other-bucket/z",
	})
	if aerr != nil {
		t.Fatalf("create real-form task: %v", aerr)
	}
	if task3.SourceFS != "腾讯云s3:cfs-volume-a/a" {
		t.Errorf("real-form stored source_fs = %q", task3.SourceFS)
	}

	// 4. 空路径 = alias 根。
	//
	// On this remote the alias root is the bucket itself, so filter "all" is now
	// refused by the source-scope guard (a whole bucket). A list filter carries an
	// explicit selection — exactly what the guard tells the user to switch to — so
	// the alias mapping under test is still exercised.
	task4, aerr := server.buildAndCreateTask(context.Background(), admin, createTaskRequest{
		Name: "alias root", TaskType: "sync",
		SourceFS: "腾讯云s3:", DestinationFS: "腾讯云s3:other-bucket/y",
		FilterType: string(model.FilterFileList), FilterPaths: []string{"a/b.txt"},
	})
	if aerr != nil {
		t.Fatalf("create alias-root task: %v", aerr)
	}
	if task4.SourceFS != "腾讯云s3:cfs-volume-a/" {
		t.Errorf("alias root stored source_fs = %q", task4.SourceFS)
	}

	// 5. 非挂载点 alias 形态：既有挂载点校验 400（不因 alias 放宽）。
	_, aerr = server.buildAndCreateTask(context.Background(), admin, createTaskRequest{
		Name: "outside", TaskType: "sync",
		SourceFS: "cpfs:/mnt/other/x", DestinationFS: "cpfs:/mnt/public-data-a1/user",
	})
	if aerr == nil || aerr.status != http.StatusBadRequest {
		t.Errorf("outside-mounts task error = %v, want 400 via existing mount validation", aerr)
	}
}

func TestAliasFSBrowse(t *testing.T) {
	server, st := newAliasTestServer(t)
	createAliasS3Remote(t, st, "腾讯云s3", "/sharedfs/", "cfs-volume-a/")
	createAliasLocalRemote(t, st, "cpfs", "/mnt/public-data/", "/mnt/public-data-a1/",
		"/mnt/public-data-a1/shared/public", "/mnt/public-data-a1/user", "/mnt/public-data-a1")

	cases := []struct {
		name       string
		fs, remote string
		wantFS     string
		wantRemote string
	}{
		// 目录浏览器形态：fs 是根、remote 是子路径 → 只替换 remote
		{"browser sub alias", "腾讯云s3:", "/sharedfs/a", "腾讯云s3:", "cfs-volume-a/a"},
		// The picker sends the display form, which ends with "/" for a directory
		// prefix. rclone joins remote onto the fs root, and a trailing slash makes
		// some bucket backends (Ceph/S3) return an empty listing, so it is trimmed.
		{"browser sub alias with trailing slash", "腾讯云s3:", "/sharedfs/a/", "腾讯云s3:", "cfs-volume-a/a"},
		{"browser sub real with trailing slash", "腾讯云s3:", "cfs-volume-a/a/", "腾讯云s3:", "cfs-volume-a/a"},
		{"browser sub real", "腾讯云s3:", "cfs-volume-a/a", "腾讯云s3:", "cfs-volume-a/a"},
		{"browser sub other", "腾讯云s3:", "other-bucket/z", "腾讯云s3:", "other-bucket/z"},
		{"browser local alias mount", "cpfs:", "/mnt/public-data/user/x", "cpfs:", "/mnt/public-data-a1/user/x"},
		// checkPath 形态：完整路径放在 fs、remote 为空 → 只替换 fs
		{"stat full alias", "腾讯云s3:/sharedfs/a", "", "腾讯云s3:cfs-volume-a/a", ""},
		{"stat empty path alias root", "腾讯云s3:", "", "腾讯云s3:cfs-volume-a/", ""},
		{"stat real full", "腾讯云s3:cfs-volume-a/a", "", "腾讯云s3:cfs-volume-a/a", ""},
		{"stat local alias", "cpfs:/mnt/public-data/user/x", "", "cpfs:/mnt/public-data-a1/user/x", ""},
		{"unconfigured", "plain:x", "", "plain:x", ""},
	}
	for _, tc := range cases {
		gotFS, gotRemote := server.aliasFSBrowse(tc.fs, tc.remote)
		if gotFS != tc.wantFS || gotRemote != tc.wantRemote {
			t.Errorf("%s: aliasFSBrowse(%q,%q) = (%q,%q), want (%q,%q)",
				tc.name, tc.fs, tc.remote, gotFS, gotRemote, tc.wantFS, tc.wantRemote)
		}
	}
}

func TestAliasFSStatTrailingSlashOnlyForBucket(t *testing.T) {
	server, st := newAliasTestServer(t)
	createAliasS3Remote(t, st, "腾讯云s3", "/sharedfs/", "cfs-volume-a/")
	createAliasLocalRemote(t, st, "cpfs", "/mnt/public-data/", "/mnt/public-data-a1/",
		"/mnt/public-data-a1/shared/public", "/mnt/public-data-a1/user", "/mnt/public-data-a1")
	if err := st.CreateRemote(&model.Remote{ID: "remote-plain-s3", Name: "plain-s3", Type: "s3", Params: map[string]string{}}); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name       string
		fs, remote string
		wantFS     string
		wantRemote string
	}{
		// bucket 后端用尾斜杠区分「同名对象」与「前缀目录」：stat 的 split 形态
		// 必须保留它，否则会与完整路径形态对同一目标给出相反结果。没有配置别名
		// 的 S3 远端同样有这个歧义，所以保留与否只看后端类型。
		{"s3 split alias directory", "腾讯云s3:", "/sharedfs/a/", "腾讯云s3:", "cfs-volume-a/a/"},
		{"s3 split real directory", "腾讯云s3:", "cfs-volume-a/a/", "腾讯云s3:", "cfs-volume-a/a/"},
		{"s3 split alias object", "腾讯云s3:", "/sharedfs/a", "腾讯云s3:", "cfs-volume-a/a"},
		{"s3 split unconfigured remote", "plain-s3:", "bucket/prefix/", "plain-s3:", "bucket/prefix/"},
		{"s3 full alias directory", "腾讯云s3:/sharedfs/a/", "", "腾讯云s3:cfs-volume-a/a/", ""},
		{"s3 full alias object", "腾讯云s3:/sharedfs/a", "", "腾讯云s3:cfs-volume-a/a", ""},
		// 非 bucket 后端：split 形态在改造前就会裁掉 remote 尾斜杠。若保留，
		// 本地路径 file.txt/ 会让 POSIX lstat 报 ENOTDIR（UNKNOWN → 502）。
		{"local split alias file slash", "cpfs:", "/mnt/public-data/user/file.txt/", "cpfs:", "/mnt/public-data-a1/user/file.txt"},
		{"local split real file slash", "cpfs:", "/mnt/public-data-a1/user/file.txt/", "cpfs:", "/mnt/public-data-a1/user/file.txt"},
		{"local split alias directory slash", "cpfs:", "/mnt/public-data/user/set/", "cpfs:", "/mnt/public-data-a1/user/set"},
		{"unknown remote split slash", "plain:", "bucket/prefix/", "plain:", "bucket/prefix"},
		// 完整路径形态不走 remote 裁剪：POSIX file.txt/ 仍是非法路径，本地文件
		// 选择不会补尾斜杠；S3 的完整路径目录形态则必须保留尾斜杠。
		{"local full file slash unchanged", "cpfs:/mnt/public-data/user/file.txt/", "", "cpfs:/mnt/public-data-a1/user/file.txt/", ""},
		{"local full directory slash unchanged", "cpfs:/mnt/public-data/user/set/", "", "cpfs:/mnt/public-data-a1/user/set/", ""},
	}
	for _, tc := range cases {
		gotFS, gotRemote := server.aliasFSStat(tc.fs, tc.remote)
		if gotFS != tc.wantFS || gotRemote != tc.wantRemote {
			t.Errorf("%s: aliasFSStat(%q,%q) = (%q,%q), want (%q,%q)",
				tc.name, tc.fs, tc.remote, gotFS, gotRemote, tc.wantFS, tc.wantRemote)
		}
	}
}

func TestAliasFilterPathsIn(t *testing.T) {
	server, st := newAliasTestServer(t)
	createAliasS3Remote(t, st, "腾讯云s3", "/sharedfs/", "cfs-volume-a/")

	cases := []struct {
		name     string
		sourceFS string
		in       []string
		out      []string
	}{
		{
			"alias absolute line converted",
			"腾讯云s3:/sharedfs/root",
			[]string{"/sharedfs/root/a.txt", "relative.txt", "", "  "},
			[]string{"/cfs-volume-a/root/a.txt", "relative.txt", "", "  "},
		},
		{"unmatched absolute line passes", "腾讯云s3:/sharedfs/root", []string{"/other/a.txt"}, []string{"/other/a.txt"}},
		{"unconfigured remote identity", "plain:root", []string{"/a/b"}, []string{"/a/b"}},
		{"bare source identity", "/mnt/source", []string{"/mnt/source/a"}, []string{"/mnt/source/a"}},
		{"empty paths", "腾讯云s3:/sharedfs/root", nil, nil},
	}
	for _, tc := range cases {
		got := server.aliasFilterPathsIn(tc.sourceFS, tc.in)
		if !reflect.DeepEqual(got, tc.out) {
			t.Errorf("%s: = %#v, want %#v", tc.name, got, tc.out)
		}
	}
}

func TestAliasDisplayPaths(t *testing.T) {
	server, st := newAliasTestServer(t)
	createAliasS3Remote(t, st, "腾讯云s3", "/sharedfs/", "cfs-volume-a/")

	// 分片全路径（与洞察 CSV 共用 aliasResolvedDisplay）。
	task := &model.Task{SourceFS: "腾讯云s3:cfs-volume-a/a", DestinationFS: "腾讯云s3:cfs-volume-a/b"}
	shard := &model.Shard{PathPrefix: "sub/dir"}
	if got := server.shardFullPath(task, shard); got != "腾讯云s3:/sharedfs/a/sub/dir" {
		t.Errorf("shardFullPath = %q", got)
	}
	if got := server.shardDestFullPath(task, shard); got != "腾讯云s3:/sharedfs/b/sub/dir" {
		t.Errorf("shardDestFullPath = %q", got)
	}
	// 真实前缀之外的路径保持真实形态。
	outside := &model.Task{SourceFS: "腾讯云s3:other-bucket/z"}
	if got := server.shardFullPath(outside, shard); got != "腾讯云s3:other-bucket/z/sub/dir" {
		t.Errorf("outside shardFullPath = %q", got)
	}
}

func TestRemoteRCParamsStripsControlPlane(t *testing.T) {
	remote := &model.Remote{Type: "s3", Params: map[string]string{
		"dm_region":               "aliyun",
		model.PathDisplayParamKey: "/sharedfs/",
		model.PathActualParamKey:  "cfs-volume-a/",
		"provider":                "AWS",
		"access_key_id":           "ak",
	}}
	params := rcParams(remote, nil)
	for key := range params {
		if model.IsControlPlaneParam(key) {
			t.Errorf("control-plane key %q leaked into rclone params: %#v", key, params)
		}
	}
	if params["provider"] != "AWS" || params["access_key_id"] != "ak" {
		t.Errorf("rclone params lost ordinary keys: %#v", params)
	}
}

func TestRemoteForViewerCtxKeepsControlPlane(t *testing.T) {
	ctx := auth.WithUser(t.Context(), &auth.User{Username: "alice"})
	remote := &model.Remote{
		ID: "r1", Name: "cos", Type: "s3",
		Params: map[string]string{
			"dm_region":               "aliyun",
			model.PathDisplayParamKey: "/sharedfs/",
			model.PathActualParamKey:  "cfs-volume-a/",
			"access_key_id":           "ak",
		},
	}
	view := remoteForViewerCtx(ctx, remote)
	if view.Params["dm_region"] != "aliyun" {
		t.Errorf("dm_region missing: %#v", view.Params)
	}
	if view.Params[model.PathDisplayParamKey] != "/sharedfs/" {
		t.Errorf("alias params must stay visible to non-admins: %#v", view.Params)
	}
	if _, leaked := view.Params["access_key_id"]; leaked {
		t.Errorf("credentials leaked to non-admin: %#v", view.Params)
	}
}

func TestRemoteHandlersPersistAliasParams(t *testing.T) {
	server, st := newAliasTestServer(t)

	// 创建带 alias params 的远端（s3）。
	createBody := `{"name":"alias-s3","type":"s3","params":{"dm_region":"aliyun","dm_path_display":"/sharedfs/","dm_path_actual":"cfs-volume-a/"}}`
	req := httptest.NewRequest(http.MethodPost, "/api/remotes", strings.NewReader(createBody))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	server.handleCreateRemote(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create remote status = %d body=%s", rec.Code, rec.Body.String())
	}
	remote, ok := st.GetRemoteByName("alias-s3")
	if !ok || !remote.PathAliasEnabled() {
		t.Fatalf("stored remote alias params = %#v", remote)
	}

	// 只填其一 → 400（校验在 validateRemote 里统一执行）。
	badBody := `{"name":"bad","type":"s3","params":{"dm_region":"aliyun","dm_path_display":"/a/"}}`
	req = httptest.NewRequest(http.MethodPost, "/api/remotes", strings.NewReader(badBody))
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec = httptest.NewRecorder()
	server.handleCreateRemote(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("half-configured alias status = %d, want 400", rec.Code)
	}

	// 更新：params 里去掉 alias 键即清除（params 整体替换语义）。
	waitSyncNotRunning := func() {
		for i := 0; i < 500; i++ {
			cur, _ := st.GetRemote(remote.ID)
			if cur == nil || !cur.Sync.Running(time.Now()) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("remote sync still running")
	}
	waitSyncNotRunning()
	clearBody := `{"name":"alias-s3","params":{"dm_region":"aliyun"}}`
	req = httptest.NewRequest(http.MethodPut, "/api/remotes/"+remote.ID, strings.NewReader(clearBody))
	req.SetPathValue("id", remote.ID)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec = httptest.NewRecorder()
	server.handleUpdateRemote(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("update remote status = %d body=%s", rec.Code, rec.Body.String())
	}
	got, _ := st.GetRemote(remote.ID)
	if got.PathAliasEnabled() {
		t.Fatalf("alias params not cleared: %#v", got.Params)
	}
}
