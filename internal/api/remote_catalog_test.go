package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

// countingRemoteStore records the remote/region lookups made by task views.
// It wraps a real Memory store so the queries are still executed; the counters
// only let a test assert that a page of tasks shares one snapshot instead of
// issuing per-task lookups.
type countingRemoteStore struct {
	store.Store

	mu              sync.Mutex
	listRemotes     int
	getRemoteByName int
	listRegions     int
	getRegionByCode int
}

func (s *countingRemoteStore) ListRemotes() []*model.Remote {
	s.mu.Lock()
	s.listRemotes++
	s.mu.Unlock()
	return s.Store.ListRemotes()
}

func (s *countingRemoteStore) GetRemoteByName(name string) (*model.Remote, bool) {
	s.mu.Lock()
	s.getRemoteByName++
	s.mu.Unlock()
	return s.Store.GetRemoteByName(name)
}

func (s *countingRemoteStore) ListRegions() []*model.Region {
	s.mu.Lock()
	s.listRegions++
	s.mu.Unlock()
	return s.Store.ListRegions()
}

func (s *countingRemoteStore) GetRegionByCode(code string) (*model.Region, bool) {
	s.mu.Lock()
	s.getRegionByCode++
	s.mu.Unlock()
	return s.Store.GetRegionByCode(code)
}

type remoteLookupCounts struct {
	listRemotes, getRemoteByName, listRegions, getRegionByCode int
}

func (s *countingRemoteStore) counts() remoteLookupCounts {
	s.mu.Lock()
	defer s.mu.Unlock()
	return remoteLookupCounts{
		listRemotes: s.listRemotes, getRemoteByName: s.getRemoteByName,
		listRegions: s.listRegions, getRegionByCode: s.getRegionByCode,
	}
}

func (s *countingRemoteStore) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listRemotes, s.getRemoteByName, s.listRegions, s.getRegionByCode = 0, 0, 0, 0
}

func TestTaskViewsShareOneRemoteCatalogPerResponse(t *testing.T) {
	base, st := newLandingTargetTestServer(t)

	// Bind a default target for volcengine; tencent is left unbound to cover
	// a mixed page. Every task below is landing with a default-resolved path.
	if rec := callLandingTarget(t, base, http.MethodPut, "/api/regions/volcengine/landing-target",
		`{"remote_id":"archive","bucket":"cfs-archive"}`, true); rec.Code != http.StatusNoContent {
		t.Fatalf("bind landing target: status=%d body=%s", rec.Code, rec.Body.String())
	}
	const taskCount = 20
	for i := 0; i < taskCount; i++ {
		id := fmt.Sprintf("landing-%02d", i)
		task := &model.Task{
			ID: id, Name: id, Owner: "alice",
			TaskType: model.TaskTypeLanding, Status: model.TaskStatusPending,
			SourceFS: "src-s3:datasets", DestinationFS: "archive:cfs-archive/volcengine/" + id,
		}
		if err := st.CreateTask(task); err != nil {
			t.Fatal(err)
		}
	}

	counting := &countingRemoteStore{Store: st}
	srv := NewServer(counting, scheduler.New(counting), nil, nil, nil)
	ctx := auth.WithUser(context.Background(), &auth.User{Username: "alice", IsAdmin: true})

	counting.reset()
	page, err := srv.humaListTasks(ctx, &ListTasksInput{TaskType: "landing", Size: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Body.Items) != taskCount {
		t.Fatalf("items=%d, want %d", len(page.Body.Items), taskCount)
	}
	for _, item := range page.Body.Items {
		if !item.DestinationFromDefault {
			t.Fatalf("task %s destination_from_default=false, want true", item.Task.ID)
		}
	}
	if got := counting.counts(); got.listRemotes != 1 || got.getRemoteByName != 0 {
		t.Fatalf("task list did %d ListRemotes and %d GetRemoteByName lookups for %d tasks; want one ListRemotes and none per-row: %+v",
			got.listRemotes, got.getRemoteByName, taskCount, got)
	}
	if got := counting.counts(); got.listRegions > 1 || got.getRegionByCode != 0 {
		t.Fatalf("task list region lookups = %+v, want at most one ListRegions and no per-row lookups", got)
	}

	counting.reset()
	if _, err := srv.humaGetTask(ctx, &getTaskInput{ID: "landing-00"}); err != nil {
		t.Fatal(err)
	}
	if got := counting.counts(); got.listRemotes > 1 {
		t.Fatalf("task detail did %d ListRemotes lookups, want at most one", got.listRemotes)
	}

	// The region list used to re-read all remotes once per region for warnings
	// and again per bound region for the landing target. It now uses one batch
	// catalog for both.
	counting.reset()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/regions", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "alice", IsAdmin: true}))
	srv.handleListRegions(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list regions: status=%d body=%s", rec.Code, rec.Body.String())
	}
	var gotRegions regionListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &gotRegions); err != nil {
		t.Fatal(err)
	}
	foundTarget := false
	for _, item := range gotRegions.Items {
		if item.Code == "volcengine" && item.LandingTarget != nil && item.LandingTarget.Bucket == "cfs-archive" {
			foundTarget = true
		}
	}
	if !foundTarget {
		t.Fatalf("regions response did not include the volcengine landing target: %+v", gotRegions.Items)
	}
	if got := counting.counts(); got.listRemotes != 1 || got.getRemoteByName != 0 {
		t.Fatalf("region list did %+v remote lookups, want one ListRemotes and no per-region lookups", got)
	}
}
