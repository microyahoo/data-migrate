package scheduler

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// TestDispatchRestoresChecksumCapabilityOnlyForChecksumTasks proves the hook
// wiring: a checksum task hands the fs specs to the capability hook after the
// region rewriter, so the override applies to the endpoint that actually
// reaches the Worker; every other conflict policy keeps the rewritten specs
// unchanged and never calls the hook.
func TestDispatchRestoresChecksumCapabilityOnlyForChecksumTasks(t *testing.T) {
	for _, tc := range []struct {
		name       string
		policy     model.ConflictPolicy
		wantSrc    string
		wantDst    string
		wantHookIn string
	}{
		{name: "checksum restores capability", policy: model.ConflictChecksum,
			wantSrc: "src-capable", wantDst: "dst-capable", wantHookIn: "src-rewritten"},
		{name: "overwrite leaves the specs alone", policy: model.ConflictOverwrite,
			wantSrc: "src-rewritten", wantDst: "dst-rewritten"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := store.NewMemory()
			worker := &model.Worker{
				ID: "worker-1", Region: "region-a", Status: model.WorkerStatusOnline,
				ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
			}
			if err := st.RegisterWorker(worker); err != nil {
				t.Fatal(err)
			}
			uow := &recordingAssignmentStore{}
			sch := New(st)
			sch.ConfigureAgentDispatch(uow)
			sch.ActivateAgentDispatch(store.SchedulerLease{LeaseKey: "primary", Owner: "server-1", Epoch: 1})
			sch.FsRegionRewriter = func(_, _, _, _, _ string, _ TransferMode) (string, string, error) {
				return "src-rewritten", "dst-rewritten", nil
			}
			hookIn := ""
			sch.FsChecksumCapability = func(src, dst string) (string, string) {
				hookIn = src
				return "src-capable", "dst-capable"
			}
			task := &model.Task{
				ID: "task-1", SourceFS: "sideA:data", DestinationFS: "sideB:data",
				ConflictPolicy: tc.policy, CreatedAt: time.Now(), UpdatedAt: time.Now(),
			}
			shard := &model.Shard{
				ID: "shard-1", TaskID: task.ID, Paths: []string{"a.txt"}, Status: model.ShardStatusPending,
			}
			if err := sch.Dispatch(context.Background(), task, shard); err != nil {
				t.Fatal(err)
			}
			var command agentv1.Command
			if err := protojson.Unmarshal(uow.params.Payload, &command); err != nil {
				t.Fatal(err)
			}
			action := command.GetStartCopy()
			if action == nil {
				t.Fatalf("action = %T, want StartCopy", command.GetAction())
			}
			if action.GetSourceFs() != tc.wantSrc || action.GetDestinationFs() != tc.wantDst {
				t.Fatalf("fs = (%q, %q), want (%q, %q)",
					action.GetSourceFs(), action.GetDestinationFs(), tc.wantSrc, tc.wantDst)
			}
			if hookIn != tc.wantHookIn {
				t.Fatalf("hook input = %q, want %q", hookIn, tc.wantHookIn)
			}
		})
	}
}
