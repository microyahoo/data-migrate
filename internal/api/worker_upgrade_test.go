package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

type upgradeTestStore struct {
	*store.Memory
	record store.WorkerUpgrade
}

func (s *upgradeTestStore) WorkerUpgrade(_ context.Context, workerID, commandID string) (*store.WorkerUpgrade, error) {
	if workerID != "node" || commandID != s.record.CommandID {
		return nil, nil
	}
	return &s.record, nil
}

type upgradeGateway struct {
	AgentCommandExecutor
	target        string
	includeRclone bool
}

func (g *upgradeGateway) QueueWorkerUpgrade(_ context.Context, _ *model.Worker, target string, includeRclone bool) (string, error) {
	g.target = target
	g.includeRclone = includeRclone
	return "test-request", nil
}

func TestWorkerUpgradeHTTP(t *testing.T) {
	st := &upgradeTestStore{Memory: store.NewMemory()}
	worker := &model.Worker{ID: "node", NodeUID: "machine", StateStoreID: "ledger", ConnectionState: "connected", AgentVersion: "v2", AvailableAgentVersion: "v1", AgentCapabilities: []string{agentcontract.AgentUpgradeCapability}}
	if err := st.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	gateway := &upgradeGateway{}
	mux := (&Server{Store: st, AgentCommands: gateway}).Routes()
	for _, tc := range []struct {
		name, method, version string
		admin                 bool
		want                  int
		upgradeStatus         string
	}{
		{"nonadmin cannot start", "POST", "v1", false, 403, ""},
		{"nonadmin cannot read", "GET", "", false, 403, ""},
		{"stale target", "POST", "v3", true, 409, ""},
		{"pin release including rollback", "POST", "v1", true, 202, "queued"},
		{"repeat while running", "POST", "v1", true, 202, "running"},
		{"repeat while awaiting receipt", "POST", "v1", true, 202, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gateway.target = ""
			st.record = store.WorkerUpgrade{CommandID: "test-request", TargetVersion: "v1", Status: tc.upgradeStatus, AwaitingReceipt: tc.upgradeStatus == "unknown"}
			req := httptest.NewRequest(tc.method, "/api/workers/node/upgrade", strings.NewReader(`{"target_version":"`+tc.version+`"}`))
			req.Header.Set("Content-Type", "application/json")
			req = req.WithContext(auth.WithUser(req.Context(), &auth.User{Username: "operator", IsAdmin: tc.admin}))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
			if rec.Code == http.StatusAccepted {
				var body struct{ Upgrade store.WorkerUpgrade }
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || gateway.target != tc.version || body.Upgrade != st.record {
					t.Fatalf("unexpected upgrade response: %s", rec.Body.String())
				}
			} else if gateway.target != "" {
				t.Fatal("rejected request queued an upgrade")
			}
		})
	}
}

func TestRcloneUpgradeHTTP(t *testing.T) {
	for _, tc := range []struct {
		name, options     string
		capable, disabled bool
		status            int
		includeRclone     bool
	}{
		{"old Agent", `,"include_rclone":true`, false, true, 409, false},
		{"scheduling enabled", `,"include_rclone":true`, true, false, 409, false},
		{"combined upgrade", `,"include_rclone":true`, true, true, 202, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := &upgradeTestStore{Memory: store.NewMemory(), record: store.WorkerUpgrade{CommandID: "test-request", TargetVersion: "same", Status: "queued", IncludeRclone: true}}
			w := &model.Worker{ID: "node", NodeUID: "host", StateStoreID: "ledger", ConnectionState: "connected", AgentVersion: "same", AvailableAgentVersion: "same", AgentCapabilities: []string{agentcontract.AgentUpgradeCapability}}
			if tc.capable {
				w.AgentCapabilities = append(w.AgentCapabilities, agentcontract.RcloneUpgradeCapability)
			}
			if tc.disabled {
				w.SchedulingState = "disabled"
				w.SchedulingReason = "operator_disabled"
				w.SchedulingDisabled = true
			}
			if err := st.RegisterWorker(w); err != nil {
				t.Fatal(err)
			}
			gateway := &upgradeGateway{}
			r := httptest.NewRequest("POST", "/api/workers/node/upgrade", strings.NewReader(`{"target_version":"same"`+tc.options+"}"))
			r.Header.Set("Content-Type", "application/json")
			r = r.WithContext(auth.WithUser(r.Context(), &auth.User{IsAdmin: true}))
			rec := httptest.NewRecorder()
			(&Server{Store: st, AgentCommands: gateway}).Routes().ServeHTTP(rec, r)
			if rec.Code != tc.status || gateway.includeRclone != tc.includeRclone {
				t.Fatalf("status %d include rclone %t: %s", rec.Code, gateway.includeRclone, rec.Body.String())
			}
		})
	}
}

type batchUpgradeTestStore struct {
	*store.Memory
	batch *store.WorkerUpgradeBatch
}

func (s *batchUpgradeTestStore) CreateWorkerUpgradeBatch(_ context.Context, id string, max int, targets []store.WorkerUpgradeTarget) (*store.WorkerUpgradeBatch, error) {
	if targets[0].WorkerID == "offline" {
		return nil, fmt.Errorf("%w: offline (offline)", store.ErrUpgradeConflict)
	}
	s.batch = &store.WorkerUpgradeBatch{ID: id, MaxConcurrent: max, Items: []store.WorkerUpgradeBatchItem{{WorkerUpgradeTarget: targets[0], Status: "waiting"}}}
	return s.batch, nil
}
func (s *batchUpgradeTestStore) WorkerUpgradeBatch(context.Context, string) (*store.WorkerUpgradeBatch, error) {
	return s.batch, nil
}

func (s *batchUpgradeTestStore) WithdrawWaitingWorkerUpgrades(context.Context, string) (*store.WorkerUpgradeBatch, error) {
	return s.batch, nil
}

func (s *batchUpgradeTestStore) ReleaseWorkerUpgradeSlot(_ context.Context, id, command string) (*store.WorkerUpgradeBatch, error) {
	if s.batch == nil || s.batch.ID != id || command != id {
		return nil, store.ErrUpgradeConflict
	}
	return s.batch, nil
}

func TestWorkerUpgradeBatchHTTP(t *testing.T) {
	st := &batchUpgradeTestStore{Memory: store.NewMemory()}
	mux := (&Server{Store: st}).Routes()
	const id = "29fc778d-c767-42f2-9e93-9a6f3eb441fe"
	const body = `{"batch_id":"` + id + `","max_concurrent":1,"targets":[{"worker_id":"w","target_version":"hash"}]}`
	const post = "/api/workers/upgrade"
	const get = "/api/worker-upgrade-batches/" + id
	for _, tc := range []struct {
		method, path, body string
		admin              bool
		status             int
	}{
		{"POST", post, body, false, 403}, {"GET", get, "", false, 403}, {"GET", get, "", true, 404},
		{"POST", post, strings.Replace(body, "concurrent\":1", "concurrent\":11", 1), true, 422},
		{"POST", post, strings.Replace(body, "hash", "../tag", 1), true, 400},
		{"POST", post, strings.Replace(body, `"w"`, `"offline"`, 1), true, 409},
		{"POST", post, body, true, 202}, {"GET", get, "", true, 200}, {"POST", get + "/withdraw", "", false, 403}, {"POST", get + "/withdraw", "", true, 200},
		{"POST", get + "/release-slot", `{"command_id":"` + id + `"}`, false, 403}, {"POST", get + "/release-slot", `{"command_id":"` + id + `"}`, true, 200},
	} {
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		r.Header.Set("Content-Type", "application/json")
		r = r.WithContext(auth.WithUser(r.Context(), &auth.User{Username: "operator", IsAdmin: tc.admin}))
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, r)
		if rec.Code != tc.status {
			t.Fatalf("%s %s returned %d, want %d: %s", tc.method, tc.path, rec.Code, tc.status, rec.Body.String())
		}
		if tc.status == 409 && !strings.Contains(rec.Body.String(), "offline (offline)") {
			t.Fatal(rec.Body.String())
		}
		if tc.status < 300 && !strings.Contains(rec.Body.String(), "waiting") {
			t.Fatal(rec.Body.String())
		}
	}
}
