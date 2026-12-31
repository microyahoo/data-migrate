package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/config"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/monitoring"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

const monitorTestRunID = "abce1200-1234-4567-89ab-000000000001"

type monitorTestStore struct {
	store.Store
	reads             int
	includeFinalBytes bool
	identityReads     int
	eventRunID        string
	boundsReads       int
	eventStart        *time.Time
	eventEnd          *time.Time
}

func (m *monitorTestStore) MonitorEventBounds(_ context.Context, _ *model.Task, id string) (*time.Time, *time.Time, error) {
	m.boundsReads++
	m.eventRunID = id
	return m.eventStart, m.eventEnd, nil
}

func (m *monitorTestStore) GetTaskMonitorIdentity(ctx context.Context, id string) (*model.Task, bool) {
	m.identityReads++
	return m.Store.GetTaskMonitorIdentity(ctx, id)
}

func (m *monitorTestStore) MonitorRun(_ context.Context, t *model.Task, id string, includeFinalBytes bool) (*store.MonitorRun, error) {
	m.reads++
	m.includeFinalBytes = includeFinalBytes
	if id != "" && !strings.EqualFold(id, monitorTestRunID) {
		return nil, nil
	}
	start, end := time.Unix(160, 0), time.Unix(320, 0)
	return &store.MonitorRun{ID: monitorTestRunID, Started: &start, Finished: &end}, nil
}

func (m *monitorTestStore) MonitorEvents(ctx context.Context, task *model.Task, id string, from, to time.Time, offset int) ([]store.MonitorEvent, error) {
	m.eventRunID = id
	return m.Store.MonitorEvents(ctx, task, id, from, to, offset)
}

func TestTaskMonitorUsesBoundExecutionID(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.FormValue("query"), `execution_id="`+monitorTestRunID+`"`) {
			http.Error(w, "expected canonical execution_id", http.StatusBadRequest)
			return
		}
		resultType := "vector"
		if r.URL.Path == "/api/v1/query_range" {
			resultType = "matrix"
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "success", "data": map[string]any{"resultType": resultType, "result": []any{}}})
	}))
	defer upstream.Close()
	m := &monitorTestStore{Store: store.NewMemory()}
	if err := m.CreateTask(&model.Task{ID: "own", Owner: "reader", TaskType: model.TaskTypeSync, ShareToken: "test-link"}); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(m, scheduler.New(m), nil, nil, nil)
	srv.monitoring.TaskEnabled = true
	srv.history = monitoring.NewClient(upstream.URL, "test", time.Minute)
	handler := srv.Routes()
	for _, view := range []string{"history&panel=task-speed", "attempts", "events"} {
		req := httptest.NewRequest(http.MethodGet, "/api/tasks/own/monitoring?share=test-link&from=160&to=280&execution="+strings.ToUpper(monitorTestRunID)+"&view="+view, nil)
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "visitor"})))
		if m.includeFinalBytes {
			t.Errorf("%s requested a shard aggregation", view)
		}
		if out.Code != http.StatusOK {
			t.Errorf("%s: %d %s", view, out.Code, out.Body.String())
		}
	}
	if m.eventRunID != monitorTestRunID {
		t.Errorf("events queried %q, want %q", m.eventRunID, monitorTestRunID)
	}
}

func TestTaskMonitorScope(t *testing.T) {
	m := &monitorTestStore{Store: store.NewMemory()}
	srv := NewServer(m, scheduler.New(m), nil, nil, nil)
	for _, task := range []*model.Task{{ID: "own", Owner: "reader", TaskType: model.TaskTypeSync, IsPublic: true, ShareToken: "token"}, {ID: "landing", Owner: "reader", TaskType: model.TaskTypeLanding}, {ID: "insight", Owner: "reader", TaskType: model.TaskTypeInsight}} {
		if e := m.CreateTask(task); e != nil {
			t.Fatal(e)
		}
	}
	if err := srv.ConfigureMonitoring(config.MonitoringConfig{Environment: "east", QueryURL: "https://vm.invalid", QueryCluster: "test", TaskEnabled: true}); err != nil {
		t.Fatal(err)
	}
	handler := srv.Routes()
	for _, tc := range []struct {
		path, user string
		admin      bool
		want       int
		reads      int
	}{
		{"own/monitoring?view=window&range=custom&from=120&to=999", "reader", false, 200, 1},
		{"own/monitoring?view=window", "other", false, 200, 1},
		{"missing/monitoring?view=window", "admin", true, 404, 0},
		{"own/monitoring?view=window&share=token", "reader", false, 200, 1},
		{"own/monitoring?view=window&execution=foreign", "reader", false, 404, 1},
		{"own/monitoring?view=window&range=custom&from=500&to=600", "reader", false, 200, 1},
		{"landing/monitoring?view=window", "reader", false, 200, 1},
		{"landing/monitoring?view=window", "admin", true, 200, 1},
		{"insight/monitoring?view=window", "admin", true, 404, 0},
		{"own/monitoring?view=history&query=up", "admin", true, 400, 0},
	} {
		m.reads = 0
		m.identityReads = 0
		req := httptest.NewRequest(http.MethodGet, "/api/tasks/"+tc.path, nil)
		req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: tc.user, IsAdmin: tc.admin}))
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req)
		if m.identityReads != 1 {
			t.Fatalf("%s: got %d task identity lookups, want one", tc.path, m.identityReads)
		}
		if out.Code != tc.want || m.reads != tc.reads {
			t.Fatalf("%s: %d reads=%d %s", tc.path, out.Code, m.reads, out.Body)
		}
		if out.Code == 200 {
			if !m.includeFinalBytes {
				t.Error("window omitted the final total")
			}
			var win taskWindow
			if err := json.Unmarshal(out.Body.Bytes(), &win); err != nil {
				t.Fatal(err)
			}
			if req.URL.Query().Get("from") == "500" {
				if win.From < win.To {
					t.Fatal("unexpected overlap")
				}
			} else if win.From != 160 || win.To != 320 {
				t.Fatalf("unclipped window %+v", win)
			}
		}
	}
}

func TestShortTaskMonitorWindow(t *testing.T) {
	s := &Server{history: monitoring.NewClient("https://unused.invalid", "test", 30*time.Second)}
	start, end := time.Unix(100, 200000000), time.Unix(110, 400000000)
	run := &store.MonitorRun{Started: &start, Finished: &end}
	for _, tc := range []struct {
		now, from, to, wantTo int64
		refresh               bool
	}{
		{120, 0, 0, 120, true},
		{200, 0, 0, 141, false},
		{200, 100, 110, 110, false},
		{200, 100, 200, 141, false},
	} {
		span := "execution"
		if tc.from != 0 {
			span = "custom"
		}
		win, err := s.monitorWindow(t.Context(), nil, run, time.Unix(tc.now, 0), span, tc.from, tc.to)
		if err != nil || win.From != 100 || win.To != tc.wantTo || win.Refresh != tc.refresh || !run.Finished.Equal(end) {
			t.Fatalf("%+v: %+v %v", tc, win, err)
		}
	}
	start, end = time.Unix(100, 900000000), time.Unix(130, 100000000)
	rounded, err := s.monitorWindow(t.Context(), nil, run, time.Unix(200, 0), "execution", 0, 0)
	if err != nil || rounded.From != 100 || rounded.To != 161 {
		t.Fatal(rounded, err)
	}
	start, end = time.Unix(100, 200000000), time.Unix(100, 800000000)
	win, err := s.monitorWindow(t.Context(), nil, run, time.Unix(200, 0), "execution", 0, 0)
	if err != nil || win.From != 100 || win.To != 131 {
		t.Fatal(win, err)
	}
	run.Latest, run.Finished = &end, nil
	win, err = s.monitorWindow(t.Context(), nil, run, time.Unix(200, 0), "execution", 0, 0)
	if err != nil || win.To != 100 || !win.Refresh {
		t.Fatal(win, err)
	}
}

func TestRecoverTaskMonitorWindow(t *testing.T) {
	var queries atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := queries.Add(1)
		q := r.FormValue("query")
		if !strings.Contains(q, `task_id="own",execution_id="`+monitorTestRunID+`"`) || !strings.Contains(q, "tfirst_over_time") || !strings.Contains(q, "tlast_over_time") {
			t.Errorf("unexpected lookup %s", q)
		}
		if n == 1 {
			w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"measure":"first"},"value":[300,"205.65"]},{"metric":{"measure":"last"},"value":[300,"205.65"]}]}}`))
		} else {
			w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
		}
	}))
	defer upstream.Close()
	m := &monitorTestStore{}
	s := &Server{Store: m, history: monitoring.NewClient(upstream.URL, "test", 30*time.Second)}
	task := &model.Task{ID: "own", CreatedAt: time.Unix(100, 0)}
	until := time.Unix(210, 0)
	run := &store.MonitorRun{ID: monitorTestRunID, Current: true}
	now := time.Unix(500, 0)
	win, err := s.monitorWindow(t.Context(), task, run, now, "execution", 0, 0)
	if err != nil || !win.Refresh || m.boundsReads != 0 || queries.Load() != 0 {
		t.Fatal("pending projection should keep polling", win, err)
	}
	run.RecoveryUntil = &until
	win, err = s.monitorWindow(t.Context(), task, run, now, "execution", 0, 0)
	if err != nil || win.From != 205 || win.To != 206 || run.Finished != nil || run.Started != nil || win.Refresh {
		t.Fatal(win, err)
	}
	win, err = s.monitorWindow(t.Context(), task, run, now, "custom", 205, 206)
	if err != nil || win.From != 205 || win.To != 206 || queries.Load() != 1 || m.boundsReads != 1 || m.eventRunID != run.ID {
		t.Fatal(win, err, queries.Load())
	}
	win, err = s.monitorWindow(t.Context(), task, run, now, "execution", 0, 0)
	if err != nil || win.From != 0 || win.To != 0 {
		t.Fatal(win, err)
	}
	assigned := time.Unix(208, 0)
	m.eventStart, m.eventEnd = &assigned, &assigned
	win, err = s.monitorWindow(t.Context(), task, run, now, "execution", 0, 0)
	if err != nil || win.From != 208 || win.To != 209 {
		t.Fatal(win, err)
	}
	late := until.Add(2*time.Minute + time.Millisecond)
	m.eventEnd = &late
	win, err = s.monitorWindow(t.Context(), task, run, now, "execution", 0, 0)
	if err != nil || win.From != 208 || win.To != 331 {
		t.Fatal("missing delayed finish", win, err)
	}
	// The events endpoint revalidates this exact interval as a custom range.
	page, err := s.monitorWindow(t.Context(), task, run, now, "custom", win.From, win.To)
	if err != nil || page.From != win.From || page.To != win.To || m.boundsReads != 4 || queries.Load() != 4 {
		t.Fatal("event page changed the interval or repeated discovery", page, err, m.boundsReads, queries.Load())
	}
}
