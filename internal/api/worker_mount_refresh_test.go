package api

import (
	"context"
	"testing"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

type mountRefreshWorker struct {
	unavailableWorkerOperations
	query func() (*agentv1.LocalMountsResult, error)
}

func (w mountRefreshWorker) QueryLocalMounts(context.Context, []string) (*agentv1.LocalMountsResult, error) {
	return w.query()
}

func TestRefreshWorkerLocalMountsConcurrentConfigChange(t *testing.T) {
	for _, changeRegion := range []bool{false, true} {
		name := "scheduling"
		if changeRegion {
			name = "region"
		}
		t.Run(name, func(t *testing.T) {
			st := store.NewMemory()
			if err := st.RegisterWorker(&model.Worker{
				ID: "w1", Region: "region-a", ConnectionState: "connected", AgentEpoch: "epoch", ConnectionID: "connection",
			}); err != nil {
				t.Fatal(err)
			}
			srv := &Server{Store: st}
			srv.workerOperationsFactory = func(*model.Worker) workerOperations {
				return mountRefreshWorker{query: func() (*agentv1.LocalMountsResult, error) {
					// Reproduce a configuration write while the mount RPC is in flight.
					w, _ := st.GetWorker("w1")
					w.MaxShards = 16
					w.SchedulingState = "disabled"
					if changeRegion {
						w.Region = "region-b"
					}
					if err := st.UpdateWorker(w); err != nil {
						t.Fatal(err)
					}
					return &agentv1.LocalMountsResult{MountPoints: []string{"/data"}}, nil
				}}
			}
			srv.refreshWorkerLocalMounts("w1")
			got, _ := st.GetWorker("w1")
			if got.MaxShards != 16 || !got.SchedulingDisabled {
				t.Fatalf("refresh overwrote scheduling: %+v", got)
			}
			if changeRegion {
				if got.Region != "region-b" || got.LocalMountCheckedAt != nil || len(got.LocalMountPoints) != 0 {
					t.Fatalf("outdated probe applied to new region: %+v", got)
				}
			} else if got.LocalMountCheckedAt == nil || len(got.LocalMountPoints) != 1 || got.LocalMountPoints[0] != "/data" {
				t.Fatalf("mounts were not refreshed: %+v", got)
			}
		})
	}
}
