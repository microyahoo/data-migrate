package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestPostgresOwnerBackfillLocksTasksInOrder(t *testing.T) {
	for scenario := 0; scenario < 9; scenario++ {
		batch := scenario > 0
		t.Run(fmt.Sprintf("batch_%t_%d", batch, scenario), func(t *testing.T) {
			pg := openIntegrationPG(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			owner := "backfill-" + uuid.NewString()
			identities := []string{}
			names := map[string]string{}
			for index := 0; index < 8; index++ {
				identity := fmt.Sprintf("%s-%d", owner, index)
				identities = append(identities, identity)
				taskOwner := owner
				if batch {
					taskOwner = identity
				}
				names[taskOwner] = "display"
				_, err := pg.pool.Exec(ctx, `INSERT INTO tasks(id,owner,name,source_fs,destination_fs,status,created_at,updated_at) VALUES($1,$2,$1,'a:','b:','pending',now(),now())`, identity, taskOwner)
				require.NoError(t, err)
			}
			t.Cleanup(func() {
				_, _ = pg.pool.Exec(context.Background(), `DELETE FROM tasks WHERE id=ANY($1)`, identities)
			})
			blocker, err := pg.pool.Begin(ctx)
			require.NoError(t, err)
			defer blocker.Rollback(context.Background())
			_, err = blocker.Exec(ctx, `SELECT id FROM tasks WHERE id=$1 FOR NO KEY UPDATE`, identities[0])
			require.NoError(t, err)
			var blockerPID int32
			require.NoError(t, blocker.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&blockerPID))
			done := make(chan error, 1)
			go func() {
				var err error
				if batch {
					_, err = pg.BackfillOwnerDisplayNames(names)
				} else {
					_, err = pg.BackfillOwnerDisplayName(owner, "display")
				}
				done <- err
			}()
			require.Eventually(t, func() bool {
				var waiting bool
				err := pg.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid)))`, blockerPID).Scan(&waiting)
				return err == nil && waiting
			}, 5*time.Second, 10*time.Millisecond)
			probe, err := pg.pool.Begin(ctx)
			require.NoError(t, err)
			_, probeError := probe.Exec(ctx, `SELECT id FROM tasks WHERE id=ANY($1) ORDER BY id FOR NO KEY UPDATE NOWAIT`, identities[1:])
			require.NoError(t, probe.Rollback(ctx))
			require.NoError(t, blocker.Rollback(ctx))
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.NoError(t, probeError, "backfill locked a later task while waiting for the first task")
			var updated int
			require.NoError(t, pg.pool.QueryRow(ctx, `SELECT count(*) FROM tasks WHERE id=ANY($1) AND owner_display_name='display'`, identities).Scan(&updated))
			require.Equal(t, len(identities), updated)
		})
	}
}

func TestPostgresConcurrentOwnerBackfillsAvoidDeadlock(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	prefix := "backfill-concurrent-" + uuid.NewString()
	identities := []string{}
	names := map[string]string{}
	for index := 0; index < 64; index++ {
		identity := fmt.Sprintf("%s-%02d", prefix, index)
		identities = append(identities, identity)
		names[identity] = "display"
		_, err := pg.pool.Exec(ctx, `INSERT INTO tasks(id,owner,name,source_fs,destination_fs,status,created_at,updated_at) VALUES($1,$1,$1,'a:','b:','pending',now(),now())`, identity)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM tasks WHERE id=ANY($1)`, identities)
	})
	start := make(chan struct{})
	finished := make(chan error, 16)
	for index := 0; index < cap(finished); index++ {
		go func() {
			<-start
			_, err := pg.BackfillOwnerDisplayNames(names)
			finished <- err
		}()
	}
	close(start)
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	for index := 0; index < cap(finished); index++ {
		select {
		case err := <-finished:
			if err != nil {
				t.Errorf("concurrent backfill: %v", err)
			}
		case <-deadline.C:
			t.Fatal("concurrent owner backfills did not finish")
		}
	}
	var updated int
	require.NoError(t, pg.pool.QueryRow(ctx, `SELECT count(*) FROM tasks WHERE id=ANY($1) AND owner_display_name='display'`, identities).Scan(&updated))
	require.Equal(t, len(identities), updated)
}

func TestPostgresOwnerBackfillPreservesNamesAndCounts(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	prefix := "backfill-values-" + uuid.NewString()
	for _, record := range []struct {
		suffix string
		owner  string
		name   string
	}{
		{suffix: "a", owner: "a"},
		{suffix: "b", owner: "b"},
		{suffix: "existing", owner: "a", name: "existing-name"},
		{suffix: "empty", owner: "empty"},
	} {
		_, err := pg.pool.Exec(ctx, `INSERT INTO tasks(id,owner,owner_display_name,name,source_fs,destination_fs,status,created_at,updated_at)
			VALUES($1,$2,$3,$1,'a:','b:','pending',now(),now())`, prefix+"-"+record.suffix, prefix+"-"+record.owner, record.name)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM tasks WHERE id=ANY($1)`, []string{prefix + "-a", prefix + "-b", prefix + "-existing", prefix + "-empty"})
	})
	updated, err := pg.BackfillOwnerDisplayNames(map[string]string{prefix + "-a": "Alice", prefix + "-b": "Bob", prefix + "-empty": "", "": "ignored"})
	require.NoError(t, err)
	require.Equal(t, 2, updated)
	for suffix, expected := range map[string]string{"a": "Alice", "b": "Bob", "existing": "existing-name", "empty": ""} {
		var actual string
		require.NoError(t, pg.pool.QueryRow(ctx, `SELECT owner_display_name FROM tasks WHERE id=$1`, prefix+"-"+suffix).Scan(&actual))
		require.Equal(t, expected, actual)
	}
	updated, err = pg.BackfillOwnerDisplayName(prefix+"-a", "not-an-overwrite")
	require.NoError(t, err)
	require.Zero(t, updated)
	updated, err = pg.BackfillOwnerDisplayNames(nil)
	require.NoError(t, err)
	require.Zero(t, updated)
}
