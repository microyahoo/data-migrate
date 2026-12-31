package store

import (
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

func newManifestFenceTask(id, version string, status model.TaskStatus) *model.Task {
	now := time.Now()
	return &model.Task{
		ID: id, Name: id, Owner: "fence",
		ManifestMode: true, ManifestVersion: version,
		ManifestState: model.ManifestStateListing, ManifestShards: 0,
		Status: status, CreatedAt: now, UpdatedAt: now,
	}
}

// A restart claim advances the manifest version under the exact orphan shape
// the sweep decided on, so a producer that commits afterwards is superseded
// rather than having a committed manifest deleted.
func TestMemoryClaimOrphanedManifestRestartFencesTheSupersededProducer(t *testing.T) {
	st := NewMemory()
	now := time.Now()
	task := newManifestFenceTask("task-claim", "manifest_v1", model.TaskStatusRunning)
	if err := st.CreateTask(task); err != nil {
		t.Fatal(err)
	}

	claimed, err := st.ClaimOrphanedManifestRestart(task.ID, "manifest_v1", "manifest_v2", now)
	if err != nil || !claimed {
		t.Fatalf("claim: claimed=%t err=%v", claimed, err)
	}
	stored, _ := st.GetTask(task.ID)
	if stored.ManifestVersion != "manifest_v2" {
		t.Fatalf("manifest version = %q, want manifest_v2", stored.ManifestVersion)
	}

	// The superseded producer still holds manifest_v1 and must not commit.
	committed, err := st.CommitTaskManifest(task.ID, "manifest_v1", 1, 1, "marker-v1", now)
	if err != nil {
		t.Fatal(err)
	}
	if committed {
		t.Fatal("a producer superseded by the restart claim committed over it")
	}

	committed, err = st.CommitTaskManifest(task.ID, "manifest_v2", 1, 1, "marker-v2", now)
	if err != nil || !committed {
		t.Fatalf("current producer commit: committed=%t err=%v", committed, err)
	}

	// A committed manifest is no longer an orphan, even at its current version.
	claimed, err = st.ClaimOrphanedManifestRestart(task.ID, "manifest_v2", "manifest_v3", now)
	if err != nil {
		t.Fatal(err)
	}
	if claimed {
		t.Fatal("a committed manifest was claimed for restart")
	}
}

func TestMemoryClaimOrphanedManifestRestartRequiresExactOrphanShape(t *testing.T) {
	now := time.Now()
	cases := []struct {
		name    string
		version string
		status  model.TaskStatus
		state   model.ManifestState
		shards  int
	}{
		{name: "version changed", version: "manifest_v2", status: model.TaskStatusRunning, state: model.ManifestStateListing},
		{name: "committed", version: "manifest_v1", status: model.TaskStatusRunning, state: model.ManifestStateCommitted},
		{name: "has shards", version: "manifest_v1", status: model.TaskStatusRunning, state: model.ManifestStateListing, shards: 3},
		{name: "canceled", version: "manifest_v1", status: model.TaskStatusCanceled, state: model.ManifestStateListing},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := NewMemory()
			task := newManifestFenceTask("task-"+tc.name, tc.version, tc.status)
			task.ManifestState = tc.state
			task.ManifestShards = tc.shards
			if err := st.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			claimed, err := st.ClaimOrphanedManifestRestart(task.ID, "manifest_v1", "manifest_new", now)
			if err != nil {
				t.Fatal(err)
			}
			if claimed {
				t.Fatalf("claim succeeded for %s", tc.name)
			}
			stored, _ := st.GetTask(task.ID)
			if stored.ManifestVersion != tc.version {
				t.Fatalf("rejected claim still advanced the version to %q", stored.ManifestVersion)
			}
		})
	}
}
