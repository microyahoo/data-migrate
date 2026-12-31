package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func receiveEvent(t *testing.T, ch chan []byte) Event {
	t.Helper()
	select {
	case raw := <-ch:
		var ev struct {
			Type    string          `json:"type"`
			Payload json.RawMessage `json:"payload"`
		}
		if err := json.Unmarshal(raw, &ev); err != nil {
			t.Fatal(err)
		}
		return Event{Type: ev.Type, Payload: ev.Payload}
	case <-time.After(time.Second):
		t.Fatal("no event published")
	}
	return Event{}
}

func TestWorkerUpdatedPayloadMatchesListView(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{ID: "w1", RCAddr: "rc", Pass: "secret", ConnectionState: "connected", SchedulingState: "enabled"}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st, Scheduler: scheduler.New(st, scheduler.WithMaxShardsPerWorker(13)), Hub: NewEventHub(nil, "")}
	ch := server.Hub.Subscribe()
	defer server.Hub.Unsubscribe(ch)

	if err := st.AdjustWorkerActiveShards("w1", 1); err != nil {
		t.Fatal(err)
	}
	server.PublishWorkerUpdated("w1")
	ev := receiveEvent(t, ch)
	if ev.Type != "worker_updated" {
		t.Fatalf("type=%s", ev.Type)
	}
	var fromEvent map[string]any
	if err := json.Unmarshal(ev.Payload.(json.RawMessage), &fromEvent); err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	listReq := httptest.NewRequest(http.MethodGet, "/api/workers", nil)
	listReq = listReq.WithContext(auth.WithUser(listReq.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	server.handleListWorkers(rec, listReq)
	var list []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil || len(list) != 1 {
		t.Fatalf("list=%s err=%v", rec.Body.String(), err)
	}
	eventJSON, _ := json.Marshal(fromEvent)
	listJSON, _ := json.Marshal(list[0])
	if string(eventJSON) != string(listJSON) {
		t.Fatalf("event payload differs from list item:\nevent=%s\nlist=%s", eventJSON, listJSON)
	}
	if _, leaked := fromEvent["pass"]; leaked {
		t.Fatal("worker password leaked into event payload")
	}
	if fromEvent["active_shards"] != float64(1) || fromEvent["revision"] != float64(2) {
		t.Fatalf("active_shards=%v revision=%v", fromEvent["active_shards"], fromEvent["revision"])
	}
	if fromEvent["max_shards"] != float64(0) || fromEvent["effective_max_shards"] != float64(13) {
		t.Fatalf("max_shards=%v effective_max_shards=%v", fromEvent["max_shards"], fromEvent["effective_max_shards"])
	}
}

func TestMemoryWorkerRevisionAdvancesOnEveryWrite(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{ID: "w1", ConnectionState: "connected", HealthState: "healthy"}); err != nil {
		t.Fatal(err)
	}
	revision := func() int64 {
		w, _ := st.GetWorker("w1")
		return w.Revision
	}
	last := revision()
	steps := []func() error{
		func() error { return st.AdjustWorkerActiveShards("w1", 1) },
		func() error { return st.SetWorkerActiveShards("w1", 0) },
		func() error { w, _ := st.GetWorker("w1"); return st.UpdateWorker(w) },
		func() error { _, err := st.MarkWorkerDisconnected("w1", time.Now()); return err },
		func() error { _, err := st.MarkDisconnectedWorkersUnhealthy("gone"); return err },
		func() error { w, _ := st.GetWorker("w1"); return st.RegisterWorker(w) },
	}
	for index, step := range steps {
		if err := step(); err != nil {
			t.Fatal(err)
		}
		if current := revision(); current <= last {
			t.Fatalf("step %d: revision %d did not advance past %d", index, current, last)
		} else {
			last = current
		}
	}
}

func TestDeleteWorkerPublishesWorkerDeleted(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{ID: "w1", ConnectionState: "disconnected"}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st, Hub: NewEventHub(nil, "")}
	ch := server.Hub.Subscribe()
	defer server.Hub.Unsubscribe(ch)

	req := httptest.NewRequest(http.MethodDelete, "/api/workers/w1", nil)
	req.SetPathValue("id", "w1")
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	server.handleDeleteWorker(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	ev := receiveEvent(t, ch)
	if ev.Type != "worker_deleted" || string(ev.Payload.(json.RawMessage)) != `{"id":"w1","revision":1}` {
		t.Fatalf("event=%s %s", ev.Type, ev.Payload)
	}
}

func expectNoEvent(t *testing.T, ch chan []byte, wait time.Duration) {
	t.Helper()
	select {
	case raw := <-ch:
		t.Fatalf("unexpected event: %s", raw)
	case <-time.After(wait):
	}
}

func TestPublishWorkerUpdatedCoalescesBursts(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{ID: "w1", ConnectionState: "connected"}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st, Hub: NewEventHub(nil, "")}
	ch := server.Hub.Subscribe()
	defer server.Hub.Unsubscribe(ch)

	for i := 0; i < 3; i++ {
		if err := st.AdjustWorkerActiveShards("w1", 1); err != nil {
			t.Fatal(err)
		}
		server.PublishWorkerUpdated("w1")
	}
	var payload struct {
		ActiveShards int   `json:"active_shards"`
		Revision     int64 `json:"revision"`
	}
	if err := json.Unmarshal(receiveEvent(t, ch).Payload.(json.RawMessage), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.ActiveShards != 3 || payload.Revision != 4 {
		t.Fatalf("coalesced event is not the latest snapshot: %+v", payload)
	}
	expectNoEvent(t, ch, 2*workerPublishCoalesce)

	// A write after the window fired schedules a new event.
	server.PublishWorkerUpdated("w1")
	receiveEvent(t, ch)
}

func TestPublishWorkerUpdatedSkipsDeletedWorker(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{ID: "w1"}); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st, Hub: NewEventHub(nil, "")}
	ch := server.Hub.Subscribe()
	defer server.Hub.Unsubscribe(ch)
	server.PublishWorkerUpdated("w1")
	if err := st.DeleteWorker("w1"); err != nil {
		t.Fatal(err)
	}
	expectNoEvent(t, ch, 2*workerPublishCoalesce)
}

func regionLocalRemote(id, region string) *model.Remote {
	return &model.Remote{
		ID: id, Name: id, Type: "local", MountPoints: []string{"/mnt/" + id},
		Params: map[string]string{dmRegionParamKey: region},
	}
}

func TestRemoteChangesPublishOnlyAffectedRegionWorkers(t *testing.T) {
	st := store.NewMemory()
	for _, w := range []*model.Worker{
		{ID: "hz-1", Region: "hz", ConnectionState: "connected"},
		{ID: "sh-1", Region: "sh", ConnectionState: "connected"},
	} {
		if err := st.RegisterWorker(w); err != nil {
			t.Fatal(err)
		}
	}
	server := &Server{Store: st, Hub: NewEventHub(nil, "")}
	ch := server.Hub.Subscribe()
	defer server.Hub.Unsubscribe(ch)

	server.publishWorkersForRemoteRegions(regionLocalRemote("r1", "hz"), &model.Remote{ID: "s3", Type: "s3"})
	var payload struct {
		ID       string   `json:"id"`
		Warnings []string `json:"warnings"`
	}
	if err := json.Unmarshal(receiveEvent(t, ch).Payload.(json.RawMessage), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.ID != "hz-1" {
		t.Fatalf("published worker=%s, want hz-1", payload.ID)
	}
	expectNoEvent(t, ch, 2*workerPublishCoalesce)
}

func TestDerivedWorkerTransitionsPublishWarningChangesAndPrune(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{ID: "w1", Region: "hz", ConnectionState: "connected"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRemote(regionLocalRemote("r1", "hz")); err != nil {
		t.Fatal(err)
	}
	server := &Server{Store: st, Hub: NewEventHub(nil, "")}
	ch := server.Hub.Subscribe()
	defer server.Hub.Unsubscribe(ch)
	now := time.Now().UTC()

	// The first observation only records a baseline.
	previous := server.publishDerivedWorkerTransitions(map[string]string{}, now)
	if _, ok := previous["w1"]; !ok {
		t.Fatalf("baseline missing: %v", previous)
	}
	expectNoEvent(t, ch, 2*workerPublishCoalesce)

	// No row write: only the derived warning changes (baseline remote removed).
	if err := st.DeleteRemote("r1"); err != nil {
		t.Fatal(err)
	}
	previous = server.publishDerivedWorkerTransitions(previous, now)
	if ev := receiveEvent(t, ch); ev.Type != "worker_updated" {
		t.Fatalf("type=%s", ev.Type)
	}

	if err := st.DeleteWorker("w1"); err != nil {
		t.Fatal(err)
	}
	if previous = server.publishDerivedWorkerTransitions(previous, now); len(previous) != 0 {
		t.Fatalf("deleted worker kept in monitor state: %v", previous)
	}
}
