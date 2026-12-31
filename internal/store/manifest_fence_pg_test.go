package store

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// The restart claim and the commit are two conditional UPDATEs on the same
// row. Whichever lands first must make the other a no-op, so a commit racing
// an orphan restart can never be deleted by it.
func TestPostgresManifestClaimFencesSupersededCommit(t *testing.T) {
	pg := openIntegrationPG(t)
	now := time.Now().UTC()
	task := newManifestFenceTask(fmt.Sprintf("pg-manifest-fence-%d", now.UnixNano()), "manifest_v1", model.TaskStatusRunning)
	if err := pg.CreateTask(task); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.DeleteTask(task.ID) })

	claimed, err := pg.ClaimOrphanedManifestRestart(task.ID, "manifest_v1", "manifest_v2", now)
	if err != nil || !claimed {
		t.Fatalf("claim: claimed=%t err=%v", claimed, err)
	}

	committed, err := pg.CommitTaskManifest(task.ID, "manifest_v1", 1, 1, "old-marker", now)
	if err != nil {
		t.Fatal(err)
	}
	if committed {
		t.Fatal("a producer superseded by the restart claim committed over it")
	}

	committed, err = pg.CommitTaskManifest(task.ID, "manifest_v2", 1, 1, "new-marker", now)
	if err != nil || !committed {
		t.Fatalf("current producer commit: committed=%t err=%v", committed, err)
	}

	stored, ok := pg.GetTask(task.ID)
	if !ok || stored.ManifestVersion != "manifest_v2" || stored.ManifestState != model.ManifestStateCommitted {
		t.Fatalf("task after commits = %+v", stored)
	}
	claimed, err = pg.ClaimOrphanedManifestRestart(task.ID, "manifest_v2", "manifest_v3", now)
	if err != nil {
		t.Fatal(err)
	}
	if claimed {
		t.Fatal("a committed manifest was claimed for restart")
	}
}

func TestPostgresManifestClaimAndCommitRaceExactlyOneWins(t *testing.T) {
	pg := openIntegrationPG(t)
	for i := 0; i < 20; i++ {
		now := time.Now().UTC()
		id := fmt.Sprintf("pg-manifest-race-%d-%d", now.UnixNano(), i)
		task := newManifestFenceTask(id, "manifest_v1", model.TaskStatusRunning)
		if err := pg.CreateTask(task); err != nil {
			t.Fatal(err)
		}

		var claimed, committed bool
		var claimErr, commitErr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			claimed, claimErr = pg.ClaimOrphanedManifestRestart(id, "manifest_v1", "manifest_v2", time.Now().UTC())
		}()
		go func() {
			defer wg.Done()
			committed, commitErr = pg.CommitTaskManifest(id, "manifest_v1", 1, 1, "race-marker", time.Now().UTC())
		}()
		wg.Wait()

		// Deleting here also removes any shard rows the commit did not create.
		_ = pg.DeleteTask(id)
		if claimErr != nil || commitErr != nil {
			t.Fatalf("iteration %d: claim err=%v commit err=%v", i, claimErr, commitErr)
		}
		if claimed == committed {
			t.Fatalf("iteration %d: claim=%t commit=%t; exactly one writer must win", i, claimed, committed)
		}
	}
}
