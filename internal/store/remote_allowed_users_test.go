package store

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestMemoryRemoteAllowedUsersRoundTrip(t *testing.T) {
	testRemoteAllowedUsersRoundTrip(t, NewMemory())
}

func TestPostgresRemoteAllowedUsersRoundTrip(t *testing.T) {
	testRemoteAllowedUsersRoundTrip(t, openIntegrationPG(t))
}

func testRemoteAllowedUsersRoundTrip(t *testing.T, st Store) {
	t.Helper()
	now := time.Now().UTC()
	remote := &model.Remote{
		ID:           "remote-users",
		Name:         "team-box",
		Type:         "s3",
		Params:       map[string]string{"dm_region": "aliyun"},
		AllowedUsers: []string{"alice", "bob"},
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if err := st.CreateRemote(remote); err != nil {
		t.Fatal(err)
	}
	if pg, ok := st.(*PG); ok {
		t.Cleanup(func() {
			// t.Context() is already canceled by the time Cleanup runs, so a
			// query using it never reaches the server and the row survives into
			// later tests. Use a fresh context for teardown.
			ctx, cancel := context.WithTimeout(context.WithoutCancel(context.Background()), 10*time.Second)
			defer cancel()
			if _, err := pg.pool.Exec(ctx, `DELETE FROM remotes WHERE id=$1`, remote.ID); err != nil {
				t.Logf("cleanup: delete remote %s: %v", remote.ID, err)
			}
		})
	}

	got, ok := st.GetRemote(remote.ID)
	if !ok {
		t.Fatal("remote not found after create")
	}
	if !reflect.DeepEqual(got.AllowedUsers, []string{"alice", "bob"}) {
		t.Fatalf("GetRemote allowed_users = %#v", got.AllowedUsers)
	}

	byName, ok := st.GetRemoteByName(remote.Name)
	if !ok || !reflect.DeepEqual(byName.AllowedUsers, []string{"alice", "bob"}) {
		t.Fatalf("GetRemoteByName allowed_users = %#v ok=%v", byName.AllowedUsers, ok)
	}

	// ListRemotes returns every remote in the database, and the shared
	// integration database may hold rows created by other tests. Assert on the
	// row this test created rather than on the table's total size.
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
	if !reflect.DeepEqual(listed.AllowedUsers, []string{"alice", "bob"}) {
		t.Fatalf("ListRemotes allowed_users = %#v", listed.AllowedUsers)
	}

	// UpdateRemote rewrites the whole row from the caller's snapshot: the
	// nil-vs-empty preservation lives in the API layer, not the store.
	updated := *got
	updated.AllowedUsers = []string{"carol"}
	if err := st.UpdateRemote(&updated); err != nil {
		t.Fatal(err)
	}
	after, _ := st.GetRemote(remote.ID)
	if !reflect.DeepEqual(after.AllowedUsers, []string{"carol"}) {
		t.Fatalf("updated allowed_users = %#v", after.AllowedUsers)
	}
}
