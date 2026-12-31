package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestWorkerEffectiveMaxShards(testContext *testing.T) {
	for _, scenario := range []struct {
		name      string
		options   []scheduler.Option
		maxShards int
		want      int
	}{
		{name: "default", want: 8},
		{name: "configured_global", options: []scheduler.Option{scheduler.WithMaxShardsPerWorker(13)}, want: 13},
		{name: "worker_override", options: []scheduler.Option{scheduler.WithMaxShardsPerWorker(13)}, maxShards: 27, want: 27},
		{name: "negative_worker_limit", options: []scheduler.Option{scheduler.WithMaxShardsPerWorker(13)}, maxShards: -1, want: 13},
		{name: "uncapped", options: []scheduler.Option{scheduler.WithMaxShardsPerWorker(0)}, want: 0},
		{name: "negative_global_limit", options: []scheduler.Option{scheduler.WithMaxShardsPerWorker(-1)}, want: 0},
		{name: "override_uncapped_global", options: []scheduler.Option{scheduler.WithMaxShardsPerWorker(0)}, maxShards: 27, want: 27},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			memory := store.NewMemory()
			if err := memory.RegisterWorker(&model.Worker{ID: "worker-1", MaxShards: scenario.maxShards, RcloneVersion: "v1.70.3"}); err != nil {
				testContext.Fatal(err)
			}
			server := &Server{Store: memory, Scheduler: scheduler.New(memory, scenario.options...)}
			for _, endpoint := range []string{"list", "get", "scheduling"} {
				testContext.Run(endpoint, func(testContext *testing.T) {
					recorder := httptest.NewRecorder()
					request := httptest.NewRequest(http.MethodGet, "/api/workers/worker-1", nil)
					request.SetPathValue("id", "worker-1")
					var response workerListItem
					switch endpoint {
					case "list":
						server.handleListWorkers(recorder, request)
						var workers []workerListItem
						if err := json.Unmarshal(recorder.Body.Bytes(), &workers); err != nil || len(workers) != 1 {
							testContext.Fatalf("invalid Worker list: %v %s", err, recorder.Body.String())
						}
						response = workers[0]
					case "get":
						server.handleGetWorker(recorder, request)
					case "scheduling":
						recorder = postWorkerScheduling(testContext, server, "worker-1", `{}`)
					}
					if recorder.Code != http.StatusOK {
						testContext.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
					}
					if endpoint != "list" {
						if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
							testContext.Fatal(err)
						}
					}
					if response.EffectiveMaxShards == nil || *response.EffectiveMaxShards != scenario.want || response.MaxShards != scenario.maxShards || response.RcloneVersion != "v1.70.3" {
						testContext.Fatalf("unexpected Worker capacity: %s", recorder.Body.String())
					}
				})
			}
			worker, _ := memory.GetWorker("worker-1")
			if worker.MaxShards != scenario.maxShards {
				testContext.Fatalf("Worker configuration changed: %+v", worker)
			}
		})
	}
}

func TestWorkerEffectiveMaxShardsUnavailable(testContext *testing.T) {
	server := &Server{}
	data, err := json.Marshal(server.workerView(&model.Worker{ID: "worker-1"}, time.Now()))
	if err != nil {
		testContext.Fatal(err)
	}
	var response map[string]any
	if err := json.Unmarshal(data, &response); err != nil {
		testContext.Fatal(err)
	}
	if _, present := response["effective_max_shards"]; present {
		testContext.Fatalf("capacity reported without a scheduler: %s", data)
	}
}
