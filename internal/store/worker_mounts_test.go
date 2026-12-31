package store

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestMemoryWorkerSnapshots(t *testing.T) {
	st := NewMemory()
	now := time.Now().UTC()
	w := &model.Worker{
		ID: "snapshot", Region: "original", AgentCapabilities: []string{"list"},
		LocalMountPoints: []string{"/data"}, MetricsSampledAt: &now, LocalMountCheckedAt: &now,
	}
	if err := st.RegisterWorker(w); err != nil {
		t.Fatal(err)
	}
	expected, _ := st.GetWorker(w.ID)
	mutate := func(w *model.Worker) {
		w.Region = "changed"
		w.AgentCapabilities[0] = "changed"
		w.LocalMountPoints[0] = "/changed"
		*w.MetricsSampledAt = time.Time{}
		*w.LocalMountCheckedAt = time.Time{}
	}
	assertStored := func() {
		t.Helper()
		got, _ := st.GetWorker(w.ID)
		if !reflect.DeepEqual(got, expected) {
			t.Fatalf("caller mutated stored Worker: got=%+v want=%+v", got, expected)
		}
	}
	mutate(w)
	assertStored()
	fetched, _ := st.GetWorker(w.ID)
	mutate(fetched)
	assertStored()
	mutate(st.ListWorkers()[0])
	assertStored()
	updated, _ := st.GetWorker(w.ID)
	if err := st.UpdateWorker(updated); err != nil {
		t.Fatal(err)
	}
	expected.Revision++
	mutate(updated)
	assertStored()
	if err := st.SetWorkerActiveShards(w.ID, 2); err != nil {
		t.Fatal(err)
	}
	if expected.ActiveShards != 0 {
		t.Fatal("store mutation changed previously returned snapshot")
	}
}

func TestMemoryWorkerLocalMountUpdates(t *testing.T) {
	testWorkerLocalMountUpdates(t, NewMemory())
}

func TestPostgresWorkerLocalMountUpdates(t *testing.T) {
	testWorkerLocalMountUpdates(t, openIntegrationPG(t))
}

func testWorkerLocalMountUpdates(t *testing.T, st Store) {
	for _, scenario := range []string{"success", "failure", "region", "epoch", "connection", "disconnected", "newer", "deleted"} {
		t.Run(scenario, func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Microsecond)
			w := &model.Worker{
				ID: "mount-update-" + scenario, Region: "region-a", ConnectionState: "connected",
				AgentEpoch: "epoch-a", ConnectionID: "connection-a", LastSeen: now,
				LocalMountPoints: []string{"/old"}, SchedulingState: "enabled", MaxShards: 8,
			}
			if err := st.RegisterWorker(w); err != nil {
				t.Fatal(err)
			}
			if pg, ok := st.(*PG); ok {
				// Registration does not claim a connection; simulate Agent hello.
				_, err := pg.pool.Exec(context.Background(), `UPDATE workers SET connection_state='connected', agent_epoch=$2, connection_id=$3 WHERE id=$1`, w.ID, w.AgentEpoch, w.ConnectionID)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _, _ = pg.pool.Exec(context.Background(), `DELETE FROM workers WHERE id=$1`, w.ID) })
			}
			update := WorkerLocalMountUpdate{
				WorkerID: w.ID, Region: w.Region, AgentEpoch: w.AgentEpoch, ConnectionID: w.ConnectionID,
				StartedAt: now, CheckedAt: now.Add(time.Second), MountPoints: []string{"/new"},
			}
			current, _ := st.GetWorker(w.ID)
			current.LocalMountPoints = []string{"/old"}
			current.MaxShards = 16
			current.SchedulingState = "disabled"
			current.PendingConfigVersion = "new-config"
			switch scenario {
			case "failure":
				update.Error = "probe timed out"
			case "region":
				update.Region = "old-region"
			case "epoch":
				update.AgentEpoch = "old-epoch"
			case "connection":
				update.ConnectionID = "old-connection"
			case "newer":
				checked := now.Add(2 * time.Second)
				current.LocalMountCheckedAt = &checked
			}
			if err := st.UpdateWorker(current); err != nil {
				t.Fatal(err)
			}
			if scenario == "disconnected" {
				if _, err := st.MarkWorkerDisconnected(w.ID, now); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "deleted" {
				if err := st.DeleteWorker(w.ID); err != nil {
					t.Fatal(err)
				}
			}
			before, _ := st.GetWorker(w.ID)
			applied, err := st.UpdateWorkerLocalMounts(update)
			wantApplied := scenario == "success" || scenario == "failure"
			if err != nil || applied != wantApplied {
				t.Fatalf("applied=%t err=%v, want %t", applied, err, wantApplied)
			}
			got, _ := st.GetWorker(w.ID)
			if !wantApplied {
				if !reflect.DeepEqual(before, got) {
					t.Fatalf("stale probe changed Worker: before=%+v after=%+v", before, got)
				}
				return
			}
			if scenario == "success" {
				before.LocalMountPoints = []string{"/new"}
			}
			if got.LocalMountCheckedAt == nil || !got.LocalMountCheckedAt.Equal(update.CheckedAt) {
				t.Fatalf("checked time=%v want=%v", got.LocalMountCheckedAt, update.CheckedAt)
			}
			before.LocalMountCheckedAt = got.LocalMountCheckedAt
			before.LocalMountCheckError = update.Error
			before.Revision++
			if !reflect.DeepEqual(before, got) {
				t.Fatalf("mount update changed unrelated fields: got=%+v want=%+v", got, before)
			}
			update.MountPoints[0] = "/mutated"
			got, _ = st.GetWorker(w.ID)
			if !reflect.DeepEqual(got, before) {
				t.Fatal("mount update stored caller-owned slice")
			}
		})
	}
}
