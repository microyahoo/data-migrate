package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestMemoryRemoteSyncLifecycle(t *testing.T) { testRemoteSyncLifecycle(t, NewMemory()) }

func TestPostgresRemoteSyncLifecycle(t *testing.T) {
	pg := openIntegrationPG(t)
	t.Cleanup(func() { _, _ = pg.pool.Exec(context.Background(), `DELETE FROM remotes WHERE id='remote-sync-test'`) })
	testRemoteSyncLifecycle(t, pg)
}

func testRemoteSyncLifecycle(t *testing.T, st Store) {
	now := time.Now().UTC()
	r := &model.Remote{ID: "remote-sync-test", Name: "remote-sync-test", Type: "s3", Params: map[string]string{"endpoint": "original"}, CreatedAt: now, UpdatedAt: now}
	if err := st.CreateRemote(r); err != nil {
		t.Fatal(err)
	}
	r.Sync = &model.RemoteSync{ID: "first", Status: model.RemoteSyncRunning, StartedAt: now, Deadline: now.Add(time.Minute), Workers: []model.RemoteSyncWorker{{WorkerID: "worker", Status: model.RemoteSyncRunning}}}
	if err := st.UpdateRemote(r); err != nil {
		t.Fatal(err)
	}
	loaded, ok := st.GetRemote(r.ID)
	if !ok || loaded.Sync.ID != "first" {
		t.Fatalf("loaded=%+v", loaded)
	}
	loaded.Params["endpoint"] = "stale"
	if err := st.UpdateRemote(loaded); !errors.Is(err, ErrRemoteSyncRunning) {
		t.Fatalf("update busy remote: %v", err)
	}
	if err := st.DeleteRemote(r.ID); !errors.Is(err, ErrRemoteSyncRunning) {
		t.Fatalf("delete busy remote: %v", err)
	}
	loaded.Sync.Workers[0].Status = model.RemoteSyncSucceeded
	if applied, err := st.UpdateRemoteSync(r.ID, loaded.Sync); err != nil || !applied {
		t.Fatalf("progress: %t %v", applied, err)
	}
	byName, _ := st.GetRemoteByName(r.Name)
	if byName.Params["endpoint"] != "original" || byName.Sync.Workers[0].Status != model.RemoteSyncSucceeded {
		t.Fatalf("progress altered config: %+v", byName)
	}
	loaded.Sync.Status = model.RemoteSyncFailed
	loaded.Sync.FinishedAt = &now
	if applied, err := st.UpdateRemoteSync(r.ID, loaded.Sync); err != nil || !applied {
		t.Fatalf("finish: %t %v", applied, err)
	}
	r.Sync.ID = "second"
	if err := st.UpdateRemote(r); err != nil {
		t.Fatal(err)
	}
	if applied, err := st.UpdateRemoteSync(r.ID, loaded.Sync); err != nil || applied {
		t.Fatalf("old result overwrote new operation: %t %v", applied, err)
	}
	r.Sync.Status = model.RemoteSyncSucceeded
	if applied, err := st.UpdateRemoteSync(r.ID, r.Sync); err != nil || !applied {
		t.Fatalf("finish second: %t %v", applied, err)
	}
	r.Sync.ID, r.Sync.Status, r.Sync.Deadline = "expired", model.RemoteSyncRunning, now.Add(-time.Minute)
	if err := st.UpdateRemote(r); err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteRemote(r.ID); err != nil {
		t.Fatalf("expired sync did not unlock: %v", err)
	}
}
