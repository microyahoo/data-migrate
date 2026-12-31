package store

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// 路径别名配置存放在 remotes.params 中，不需要新增列。这里验证带 dm_ 前缀键的
// params 在 PG / Memory 两种 store 上都能无损往返（创建、按 ID/名称读取、列表、
// 更新时整体替换）。
func TestMemoryRemoteAliasParamsRoundTrip(t *testing.T) {
	testRemoteAliasParamsRoundTrip(t, NewMemory())
}

func TestPostgresRemoteAliasParamsRoundTrip(t *testing.T) {
	testRemoteAliasParamsRoundTrip(t, openIntegrationPG(t))
}

func testRemoteAliasParamsRoundTrip(t *testing.T, st Store) {
	t.Helper()
	now := time.Now().UTC()
	remote := &model.Remote{
		ID:           "remote-alias-params",
		Name:         "aliased-box",
		Type:         "s3",
		Params:       map[string]string{"dm_region": "aliyun", "dm_path_display": "/sharedfs/", "dm_path_actual": "cfs-volume-a/"},
		MountPoints:  []string{},
		AllowedUsers: []string{},
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if err := st.CreateRemote(remote); err != nil {
		t.Fatal(err)
	}
	if pg, ok := st.(*PG); ok {
		t.Cleanup(func() {
			// t.Context() is already cancelled when cleanups run, so the row
			// would survive and make the next suite run fail on the primary
			// key.
			_, _ = pg.pool.Exec(context.Background(), `DELETE FROM remotes WHERE id=$1`, remote.ID)
		})
	}

	got, ok := st.GetRemote(remote.ID)
	if !ok {
		t.Fatal("remote not found after create")
	}
	if got.Params["dm_path_display"] != "/sharedfs/" || got.Params["dm_path_actual"] != "cfs-volume-a/" {
		t.Fatalf("GetRemote alias params = %#v", got.Params)
	}
	if !got.PathAliasEnabled() {
		t.Fatal("PathAliasEnabled() = false after round trip")
	}

	byName, ok := st.GetRemoteByName(remote.Name)
	if !ok || byName.Params["dm_path_display"] != "/sharedfs/" {
		t.Fatalf("GetRemoteByName alias params = %#v ok=%v", byName, ok)
	}

	// ListRemotes 返回库中所有远端。集成库可能已被其它用例写入数据，因此只
	// 在本用例自己创建的条目上断言存在性与参数，不能假设整库只有一个远端。
	var listed *model.Remote
	for _, candidate := range st.ListRemotes() {
		if candidate.ID == remote.ID {
			listed = candidate
			break
		}
	}
	if listed == nil {
		t.Fatal("created remote is missing from ListRemotes")
	}
	if listed.Params["dm_path_actual"] != "cfs-volume-a/" {
		t.Fatalf("ListRemotes alias params = %#v", listed.Params)
	}

	// 更新时 params 整体替换：去掉两个 alias 键即关闭别名，其余键保留。
	updated := *got
	updated.Params = map[string]string{"dm_region": "aliyun"}
	updated.UpdatedAt = now.Add(time.Minute)
	if err := st.UpdateRemote(&updated); err != nil {
		t.Fatal(err)
	}
	got, _ = st.GetRemote(remote.ID)
	if _, exists := got.Params["dm_path_display"]; exists {
		t.Fatalf("alias params not cleared: %#v", got.Params)
	}
	if got.PathAliasEnabled() {
		t.Fatal("PathAliasEnabled() = true after clearing params")
	}
	if !reflect.DeepEqual(updated.Params, got.Params) {
		t.Fatalf("params = %#v, want %#v", got.Params, updated.Params)
	}
}
