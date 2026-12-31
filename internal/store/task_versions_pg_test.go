package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestPostgresLookupTaskVersions(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := context.Background()
	suffix := time.Now().UnixNano()
	ids := []string{
		fmt.Sprintf("task-versions-a-%d", suffix),
		fmt.Sprintf("task-versions-b-%d", suffix),
	}
	now := time.Now().UTC()
	for i, id := range ids {
		if err := pg.CreateTask(&model.Task{
			ID: id, Name: id, SourceFS: "a:/src", DestinationFS: "b:/dst",
			Status: model.TaskStatusCompleted, ManifestVersion: fmt.Sprintf("manifest_%d", i+1),
			CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pg.DeleteTask(id) })
	}

	missing := fmt.Sprintf("task-versions-missing-%d", suffix)
	got, err := pg.LookupTaskVersions(ctx, append(append([]string(nil), ids...), missing))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(ids) {
		t.Fatalf("versions = %v, want exactly %d entries", got, len(ids))
	}
	for i, id := range ids {
		want := fmt.Sprintf("manifest_%d", i+1)
		if got[id] != want {
			t.Fatalf("version of %s = %q, want %q", id, got[id], want)
		}
	}
	if _, ok := got[missing]; ok {
		t.Fatalf("missing task %s reported a version", missing)
	}

	empty, err := pg.LookupTaskVersions(ctx, nil)
	if err != nil || len(empty) != 0 {
		t.Fatalf("nil ids returned %v, %v", empty, err)
	}
}

// A query failure must surface as an error so the GC aborts the round instead
// of treating every task as missing.
func TestPostgresLookupTaskVersionsReturnsQueryError(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := pg.LookupTaskVersions(ctx, []string{"task-any"}); err == nil {
		t.Fatal("cancelled context must return an error, not an empty result")
	}
}
