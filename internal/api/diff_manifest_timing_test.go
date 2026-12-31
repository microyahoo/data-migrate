package api

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

type diffTimingExecutor func(*agentv1.Command) (any, error)

func (f diffTimingExecutor) Execute(_ context.Context, _, _, _ string, cmd *agentv1.Command) (store.AgentCommandOutcome, error) {
	result, err := f(cmd)
	if err != nil {
		return store.AgentCommandOutcome{}, err
	}
	data, err := json.Marshal(result)
	return store.AgentCommandOutcome{ResultData: data}, err
}

func TestDiffManifestPreservesTransferTimingAfterSorting(t *testing.T) {
	for _, failSort := range []bool{false, true} {
		t.Run(fmt.Sprintf("sort_failure=%t", failSort), func(t *testing.T) {
			st := store.NewMemory()
			task := &model.DiffManifestTask{ID: "diff-timing", ListType: "all_files"}
			if err := st.CreateDiffManifestTask(task); err != nil {
				t.Fatal(err)
			}
			var copyStarted, copyObserved time.Time
			s := &Server{Store: st, AgentCommands: diffTimingExecutor(func(cmd *agentv1.Command) (any, error) {
				if action := cmd.GetBuildDiffInventory(); action != nil {
					return &agentv1.DiffInventoryResult{LocalPath: "/work/inventory.raw.txt", Lines: 10}, nil
				}
				action := cmd.GetBuildDiffManifest()
				switch action.GetPhase() {
				case agentcontract.DiffManifestPhaseStageProbe:
					return &agentv1.DiffManifestResult{SourceRawPath: "/work/probe-a", DestinationRawPath: "/work/probe-b"}, nil
				case agentcontract.DiffManifestPhaseStage:
					current, _ := st.GetDiffManifestTask(task.ID)
					copyStarted = *current.RawCopyStartedAt
					copyObserved = time.Now().UTC()
					return &agentv1.DiffManifestResult{SourceRawPath: "/work/processor/source.raw.txt", DestinationRawPath: "/work/processor/destination.raw.txt"}, nil
				case agentcontract.DiffManifestPhaseSort:
					if action.ManifestPath != "/work/processor/source.raw.txt" || action.TargetInventoryPath != "/work/processor/destination.raw.txt" {
						return nil, fmt.Errorf("sort used producer paths")
					}
					if failSort {
						return nil, fmt.Errorf("sort source inventory: signal: killed")
					}
					return &agentv1.DiffManifestResult{SourceSortedPath: "/work/source.sorted", DestinationSortedPath: "/work/destination.sorted"}, nil
				case agentcontract.DiffManifestPhaseCompare:
					return &agentv1.DiffManifestResult{OutputPath: "/work/diff.txt"}, nil
				default:
					return nil, fmt.Errorf("unexpected phase %s", action.GetPhase())
				}
			})}
			worker := &model.Worker{ID: "worker", Region: "region-a"}
			s.runDiffManifestTask(task, &listWorkerSelection{Worker: worker, FS: "/source"}, &listWorkerSelection{Worker: worker, FS: "/destination"}, "", "")
			got, _ := st.GetDiffManifestTask(task.ID)
			want := model.DiffManifestCompleted
			if failSort {
				want = model.DiffManifestFailed
			}
			if got.Status != want {
				t.Fatalf("status=%s error=%s", got.Status, got.LastError)
			}
			if got.RawCopyStartedAt == nil || !got.RawCopyStartedAt.Equal(copyStarted) {
				t.Fatalf("copy start overwritten: got=%v want=%v", got.RawCopyStartedAt, copyStarted)
			}
			if got.RawCopyCompletedAt == nil || got.RawCopyCompletedAt.Before(copyObserved) || got.SortStartedAt == nil || got.SortStartedAt.Before(*got.RawCopyCompletedAt) {
				t.Fatalf("invalid phase timestamps: %+v", got)
			}
			if got.RawCopyStartedAt == got.SortStartedAt {
				t.Fatal("copy and sort share a timestamp pointer")
			}
		})
	}
}
