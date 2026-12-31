package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

func postWorkerScheduling(t *testing.T, srv *Server, id, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/workers/"+id+"/scheduling", strings.NewReader(body))
	req.SetPathValue("id", id)
	req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "admin", IsAdmin: true}))
	rec := httptest.NewRecorder()
	srv.handleSetWorkerScheduling(rec, req)
	return rec
}

func TestSetWorkerSchedulingLegacyFieldName(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{ID: "w1", Status: model.WorkerStatusOnline, ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy"}); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: st, Hub: NewEventHub(nil, "")}

	rec := postWorkerScheduling(t, srv, "w1", `{"scheduling_disabled":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, http.StatusOK, rec.Body.String())
	}
	got, _ := st.GetWorker("w1")
	if !got.SchedulingDisabled || got.SchedulingState != "disabled" {
		t.Fatalf("legacy scheduling_disabled=true not applied: %+v", got)
	}
}

func TestSetWorkerSchedulingResumeAndConfig(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{ID: "w1", Status: model.WorkerStatusOnline, ConnectionState: "connected", SchedulingState: "disabled", SchedulingDisabled: true, SchedulingReason: "operator_disabled", MaxShards: 8}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRegion(&model.Region{ID: "r1", Code: "hz", Name: "杭州"}); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: st, Hub: NewEventHub(nil, "")}

	// 恢复调度 + 改分片上限和区域（React 前端 saveEdit 实际发送的 payload）
	rec := postWorkerScheduling(t, srv, "w1", `{"disabled":false,"max_shards":16,"region":"hz"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (body=%s)", rec.Code, http.StatusOK, rec.Body.String())
	}
	var resp model.Worker
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.SchedulingDisabled || resp.SchedulingState != "enabled" || resp.SchedulingReason != "" {
		t.Fatalf("resume not applied: %+v", resp)
	}
	if resp.MaxShards != 16 || resp.Region != "hz" {
		t.Fatalf("config not applied: max_shards=%d region=%q", resp.MaxShards, resp.Region)
	}
}

func TestSetWorkerSchedulingRejectsUnknownRegion(t *testing.T) {
	st := store.NewMemory()
	if err := st.RegisterWorker(&model.Worker{ID: "w1", Status: model.WorkerStatusOnline, ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy"}); err != nil {
		t.Fatal(err)
	}
	srv := &Server{Store: st, Hub: NewEventHub(nil, "")}

	rec := postWorkerScheduling(t, srv, "w1", `{"disabled":false,"region":"no-such-region"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}
