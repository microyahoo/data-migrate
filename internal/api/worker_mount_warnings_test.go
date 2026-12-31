package api

import (
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// A region without any local remote has no mount baseline to verify against,
// so neither a stale check error nor a never-completed check may surface a
// warning — the connection-time probe still runs and keeps the snapshot
// fresh for when a local remote appears later.
func TestWorkerMountWarningsSuppressedWithoutLocalRemoteBaseline(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRegion(&model.Region{ID: "r1", Code: "hz", Name: "杭州"}); err != nil {
		t.Fatal(err)
	}
	// Only an S3 remote exists for this region.
	if err := st.CreateRemote(&model.Remote{Name: "s3-hz", Type: "s3", Params: map[string]string{dmRegionParamKey: "hz"}}); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: st}
	worker := &model.Worker{
		ID: "w1", Status: model.WorkerStatusOnline, ConnectionState: "connected",
		Region: "hz", LocalMountCheckError: "context deadline exceeded",
	}
	if warnings := srv.workerMountWarnings(worker); len(warnings) != 0 {
		t.Fatalf("stale check error without local baseline = %v, want no warnings", warnings)
	}
	neverChecked := *worker
	neverChecked.LocalMountCheckError = ""
	if warnings := srv.workerMountWarnings(&neverChecked); len(warnings) != 0 {
		t.Fatalf("pending check without local baseline = %v, want no warnings", warnings)
	}
}

// With a local remote in the worker's region the warnings keep their original
// meaning: a stale check error is surfaced, and a missing mount point is
// reported against the remote's baseline.
func TestWorkerMountWarningsSurfaceWithLocalRemoteBaseline(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRegion(&model.Region{ID: "r1", Code: "hz", Name: "杭州"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{
		Name: "local-hz", Type: "local", Params: map[string]string{dmRegionParamKey: "hz"},
		MountPoints: []string{"/data/storage"},
	}); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: st}
	checkedAt := time.Now().UTC()
	worker := &model.Worker{
		ID: "w1", Status: model.WorkerStatusOnline, ConnectionState: "connected",
		Region: "hz", LocalMountCheckError: "context deadline exceeded",
		LocalMountCheckedAt: &checkedAt, LocalMountPoints: []string{"/data/storage"},
	}
	warnings := srv.workerMountWarnings(worker)
	if len(warnings) != 1 || !strings.Contains(warnings[0], "context deadline exceeded") {
		t.Fatalf("warnings = %v, want only the stale check error", warnings)
	}

	unmounted := *worker
	unmounted.LocalMountPoints = nil
	unmounted.LocalMountCheckError = ""
	warnings = srv.workerMountWarnings(&unmounted)
	if len(warnings) != 1 || !strings.Contains(warnings[0], "/data/storage") {
		t.Fatalf("warnings = %v, want the missing mount point", warnings)
	}
}

// A failed probe leaves the snapshot content untrustworthy: only the check
// error is surfaced, never a missing-mount claim derived from old data.
func TestWorkerMountWarningsSuppressMissingClaimOnFailedCheck(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRegion(&model.Region{ID: "r1", Code: "hz", Name: "杭州"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{
		Name: "local-hz", Type: "local", Params: map[string]string{dmRegionParamKey: "hz"},
		MountPoints: []string{"/data/storage"},
	}); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: st}
	checkedAt := time.Now().UTC()
	worker := &model.Worker{
		ID: "w1", Status: model.WorkerStatusOnline, ConnectionState: "connected",
		Region: "hz", LocalMountCheckError: "context deadline exceeded",
		LocalMountCheckedAt: &checkedAt,
	}
	warnings := srv.workerMountWarnings(worker)
	if len(warnings) != 1 || !strings.Contains(warnings[0], "context deadline exceeded") || strings.Contains(warnings[0], "/data/storage") {
		t.Fatalf("warnings = %v, want only the check error without a missing-mount claim", warnings)
	}
}

// A snapshot predating a remote's latest update cannot prove a mount point
// is missing: the warning names the stale snapshot instead of claiming the
// mount point is absent.
func TestWorkerMountWarningsTreatStaleSnapshotAsPending(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRegion(&model.Region{ID: "r1", Code: "hz", Name: "杭州"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{
		Name: "local-hz", Type: "local", Params: map[string]string{dmRegionParamKey: "hz"},
		MountPoints: []string{"/data/storage"},
		UpdatedAt:   time.Now().UTC().Add(time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: st}
	checkedAt := time.Now().UTC()
	worker := &model.Worker{
		ID: "w1", Status: model.WorkerStatusOnline, ConnectionState: "connected",
		Region: "hz", LocalMountCheckedAt: &checkedAt,
	}
	warnings := srv.workerMountWarnings(worker)
	if len(warnings) != 1 || !strings.Contains(warnings[0], "早于") || strings.Contains(warnings[0], "/data/storage") {
		t.Fatalf("warnings = %v, want the stale-snapshot notice without a missing-mount claim", warnings)
	}
}

// A snapshot beyond MountSnapshotMaxAge is expired even if it was successful:
// the warning reports the expiry instead of a missing-mount claim.
func TestWorkerMountWarningsTreatExpiredSnapshotAsPending(t *testing.T) {
	st := store.NewMemory()
	if err := st.CreateRegion(&model.Region{ID: "r1", Code: "hz", Name: "杭州"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(&model.Remote{
		Name: "local-hz", Type: "local", Params: map[string]string{dmRegionParamKey: "hz"},
		MountPoints: []string{"/data/storage"},
	}); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: st}
	expiredAt := time.Now().UTC().Add(-2 * model.MountSnapshotMaxAge)
	worker := &model.Worker{
		ID: "w1", Status: model.WorkerStatusOnline, ConnectionState: "connected",
		Region: "hz", LocalMountCheckedAt: &expiredAt,
	}
	warnings := srv.workerMountWarnings(worker)
	if len(warnings) != 1 || !strings.Contains(warnings[0], "已过期") || strings.Contains(warnings[0], "/data/storage") {
		t.Fatalf("warnings = %v, want the expired-snapshot notice without a missing-mount claim", warnings)
	}
}
