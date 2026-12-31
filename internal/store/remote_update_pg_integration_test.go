package store

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// TestPostgresUpdateRemotesIsAtomic exercises the real transaction: a batch
// that fails partway (missing row or a syncing row after a valid first update)
// must leave every row untouched, at both the Go and storage levels.
func TestPostgresUpdateRemotesIsAtomic(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	ids := []string{"u-a-" + suffix, "u-b-" + suffix, "u-c-" + suffix}
	cleanup := func() {
		_, _ = pg.pool.Exec(ctx, `DELETE FROM remotes WHERE id = ANY($1)`, ids)
	}
	cleanup()
	t.Cleanup(cleanup)

	now := time.Now()
	seed := []*model.Remote{
		{ID: ids[0], Name: "ua-" + suffix, Type: "s3", Params: map[string]string{"dm_region": "r1"}},
		{ID: ids[1], Name: "ub-" + suffix, Type: "s3", Params: map[string]string{"dm_region": "r1"}},
		{ID: ids[2], Name: "uc-" + suffix, Type: "s3", Params: map[string]string{"dm_region": "r1"}},
	}
	for _, r := range seed {
		if err := pg.CreateRemote(r); err != nil {
			t.Fatalf("seed remote: %v", err)
		}
	}
	// Put the middle row into an active sync. UpdateRemotes updates in ID order,
	// so with ids sorted u-a < u-b < u-c the first row is already UPDATEd inside
	// the transaction when the syncing row fails; only a real rollback keeps it
	// unchanged after the function returns.
	if _, err := pg.pool.Exec(ctx, `UPDATE remotes SET sync = $2::jsonb WHERE id = $1`,
		ids[1], fmt.Sprintf(`{"id":"sync-%s","status":"running","deadline":"%s"}`,
			suffix, now.Add(time.Hour).UTC().Format(time.RFC3339Nano))); err != nil {
		t.Fatalf("mark syncing: %v", err)
	}

	update := func(id, name string, bucket string) *model.Remote {
		return &model.Remote{
			ID: id, Name: name, Type: "s3",
			Params:    map[string]string{"dm_region": "r1", "dm_landing_bucket": bucket},
			UpdatedAt: now,
		}
	}
	afterA := update(ids[0], "ua-new-"+suffix, "bucket-a")
	afterB := update(ids[1], "ub-new-"+suffix, "bucket-b")
	afterC := update(ids[2], "uc-new-"+suffix, "bucket-c")

	// Case 1: a syncing row later in the batch rejects the whole batch.
	err := pg.UpdateRemotes([]*model.Remote{afterA, afterB, afterC})
	if err == nil || !strings.Contains(err.Error(), ErrRemoteSyncRunning.Error()) {
		t.Fatalf("UpdateRemotes with syncing row error = %v, want ErrRemoteSyncRunning text", err)
	}
	gotA, ok := pg.GetRemote(ids[0])
	if !ok {
		t.Fatal("row a missing")
	}
	if gotA.Name != seed[0].Name || gotA.Params["dm_landing_bucket"] != "" {
		t.Fatalf("first row was not rolled back: %+v", gotA)
	}
	if gotC, _ := pg.GetRemote(ids[2]); gotC.Name != seed[2].Name || gotC.Params["dm_landing_bucket"] != "" {
		t.Fatalf("row c changed despite failed batch: %+v", gotC)
	}
	var storedA string
	if err := pg.pool.QueryRow(ctx, `SELECT name FROM remotes WHERE id=$1`, ids[0]).Scan(&storedA); err != nil || storedA != seed[0].Name {
		t.Fatalf("at storage level row a name=%q err=%v, want unchanged %q", storedA, err, seed[0].Name)
	}

	// Case 2: a missing row rejects the whole batch without touching earlier rows.
	missing := update("missing-"+suffix, "missing", "b")
	if err := pg.UpdateRemotes([]*model.Remote{afterA, missing}); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("UpdateRemotes with missing row error = %v, want not found", err)
	}
	if got, _ := pg.GetRemote(ids[0]); got.Name != seed[0].Name || got.Params["dm_landing_bucket"] != "" {
		t.Fatalf("first row changed before missing-row failure: %+v", got)
	}

	// Case 3: the same batch without the syncing/missing rows commits atomically.
	if err := pg.UpdateRemotes([]*model.Remote{afterA, afterC}); err != nil {
		t.Fatalf("valid UpdateRemotes: %v", err)
	}
	gotA, _ = pg.GetRemote(ids[0])
	gotC, _ := pg.GetRemote(ids[2])
	if gotA.Name != afterA.Name || gotA.Params["dm_landing_bucket"] != "bucket-a" {
		t.Fatalf("row a not updated: %+v", gotA)
	}
	if gotC.Name != afterC.Name || gotC.Params["dm_landing_bucket"] != "bucket-c" {
		t.Fatalf("row c not updated: %+v", gotC)
	}
	// The syncing row is unchanged by the committed batch too.
	if gotB, _ := pg.GetRemote(ids[1]); gotB.Name != seed[1].Name || gotB.Params["dm_landing_bucket"] != "" {
		t.Fatalf("syncing row changed by unrelated commit: %+v", gotB)
	}
	// Empty batch is a no-op.
	if err := pg.UpdateRemotes(nil); err != nil {
		t.Fatalf("empty UpdateRemotes: %v", err)
	}
}
