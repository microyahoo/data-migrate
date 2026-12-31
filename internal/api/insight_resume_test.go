package api

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func runningExportTask(status model.DiffManifestStatus) *model.DiffManifestTask {
	return &model.DiffManifestTask{
		ID: "diff_1", Name: "export", SourceFS: "/mnt/data", SourceRegion: "cn",
		ListType: model.DiffManifestListTypeAll, Status: status,
		SourceWorkerID: "w1", ProcessorWorkerID: "w1",
		SourceRawPath: "/work/inventory.raw.txt",
		ExportAttrs:   []string{"Path", "Size"},
	}
}

func connectedWorker() *model.Worker {
	return &model.Worker{
		ID: "w1", Region: "cn",
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		LastSeen: time.Now().UTC(),
	}
}

func newResumeSweepServer(t *testing.T, task *model.DiffManifestTask, worker *model.Worker) *Server {
	t.Helper()
	st := store.NewMemory()
	if worker != nil {
		if err := st.RegisterWorker(worker); err != nil {
			t.Fatal(err)
		}
	}
	if task != nil {
		if err := st.CreateDiffManifestTask(task); err != nil {
			t.Fatal(err)
		}
	}
	return &Server{Store: st}
}

// commandPayload builds the payload the way the Agent store ACTUALLY holds it.
//
// This must go through the Command wrapper: the stored bytes are protojson of the
// whole Command, so the job id sits at
//
//	{"build_diff_manifest":{"job_id":"..."}}
//
// An earlier version of this helper marshalled BuildDiffManifest directly. It
// made the test pass while the production parser -- which unmarshalled the same
// way -- returned "" for every real command, so the sweep saw every task as
// unowned and re-dispatched tasks that were still executing.
func commandPayload(t *testing.T, jobID string) json.RawMessage {
	t.Helper()
	return attrsPayload(t, jobID)
}

// attrsPayload builds an export_attrs command the way the store holds it.
func attrsPayload(t *testing.T, jobID string) json.RawMessage {
	t.Helper()
	return mustMarshal(t, &agentv1.Command{Action: &agentv1.Command_BuildDiffManifest{
		BuildDiffManifest: &agentv1.BuildDiffManifest{
			JobId: jobID,
			Phase: agentcontract.DiffManifestPhaseExportAttrs,
		},
	}})
}

// inventoryPayload builds a LISTING command: same job id, different result message.
func inventoryPayload(t *testing.T, jobID string) json.RawMessage {
	t.Helper()
	return mustMarshal(t, &agentv1.Command{Action: &agentv1.Command_BuildDiffInventory{
		BuildDiffInventory: &agentv1.BuildDiffInventory{
			JobId: jobID,
			Phase: agentcontract.DiffInventoryPhaseList,
		},
	}})
}

func mustMarshal(t *testing.T, message proto.Message) json.RawMessage {
	t.Helper()
	payload, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

// classifyInsightCommands decides whether the delivery layer still owns a task,
// whether a result is waiting to be collected, or whether nothing is happening.
func TestClassifyInsightCommands(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	payload := commandPayload(t, task.ID)

	cases := []struct {
		name          string
		statuses      []string
		wantActive    bool
		wantCompleted bool
		wantFailed    bool
	}{
		{"no commands", nil, false, false, false},
		{"executing owns it", []string{"executing"}, true, false, false},
		{"pending owns it", []string{"pending"}, true, false, false},
		{"sent owns it", []string{"sent"}, true, false, false},
		{"unknown owns it", []string{"unknown"}, true, false, false},
		{"completed is collectable", []string{"completed"}, false, true, false},
		{"failed is retryable", []string{"failed"}, false, false, true},
		{"expired counts as failed", []string{"expired"}, false, false, true},
		{
			// A late "completed" from an uncollected run and a live retry can
			// coexist: active wins, because the live one is still writing.
			"active beats completed", []string{"completed", "executing"}, true, true, false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			commands := make([]store.AgentCommand, 0, len(tc.statuses))
			for i, status := range tc.statuses {
				commands = append(commands, store.AgentCommand{
					CommandID: "cmd-" + string(rune('a'+i)),
					WorkerID:  "w1",
					Status:    status,
					Payload:   payload,
				})
			}
			state := classifyInsightCommands(task, commands)
			if state.active != tc.wantActive {
				t.Fatalf("active = %v, want %v", state.active, tc.wantActive)
			}
			if (len(state.completed) > 0) != tc.wantCompleted {
				t.Fatalf("completed = %d, want presence %v", len(state.completed), tc.wantCompleted)
			}
			if (len(state.failed) > 0) != tc.wantFailed {
				t.Fatalf("failed = %d, want presence %v", len(state.failed), tc.wantFailed)
			}
		})
	}
}

// Commands belonging to another job must be ignored: the sweep scans one
// Worker, which serves many tasks.
func TestClassifyInsightCommandsIgnoresOtherJobs(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	commands := []store.AgentCommand{{
		CommandID: "cmd-other", WorkerID: "w1", Status: "executing",
		Payload: commandPayload(t, "diff_other"),
	}}
	state := classifyInsightCommands(task, commands)
	if state.active {
		t.Fatal("a command for another job made this task look active")
	}
}

// A task whose runner died while the Worker was offline must NOT be re-dispatched
// to another Worker: the checkpoint is on that Worker's disk, so a different one
// would restart from zero.
func TestInsightSweepWaitsForOfflinePinnedWorker(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	worker := connectedWorker()
	worker.ConnectionState = "disconnected"
	worker.LastSeen = time.Now().UTC().Add(-2 * time.Minute)
	s := newResumeSweepServer(t, task, worker)

	s.sweepOneInsightTask(context.Background(), task)

	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.Status != model.DiffManifestAttributing {
		t.Fatalf("status = %s, want attributing (the worker may come back)", got.Status)
	}
}

// A Worker gone for good must produce an actionable failure, not a task that
// spins forever.
func TestInsightSweepFailsTaskWhenWorkerGone(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	worker := connectedWorker()
	worker.ConnectionState = "disconnected"
	worker.LastSeen = time.Now().UTC().Add(-insightWorkerGoneAfter - time.Hour)
	s := newResumeSweepServer(t, task, worker)

	s.sweepOneInsightTask(context.Background(), task)

	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.Status != model.DiffManifestFailed {
		t.Fatalf("status = %s, want failed", got.Status)
	}
	if got.LastError == "" {
		t.Fatal("failed task has no LastError; the user would not know why")
	}
}

// A result sitting uncollected must be APPLIED, not re-run. Re-running a
// finished 12-minute pass is the waste this sweep exists to prevent.
func TestHandleInsightCommandsTakesOverCompletedResult(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	worker := connectedWorker()
	exec := &recordingOutcomeExecutor{outcome: store.AgentCommandOutcome{
		Status:   "completed",
		Complete: true,
		ResultData: mustJSON(t, &agentv1.DiffManifestResult{
			AttrsPath: "/w/attrs.tsv", AttrsLines: 42, AttrsBytes: 900,
			FilesPath: "/w/files.txt", Executed: proto.Bool(true),
		}),
	}}
	s := newResumeSweepServer(t, task, worker)
	s.AgentCommands = exec

	s.handleInsightCommands(context.Background(), task, worker, []store.AgentCommand{{
		CommandID: "cmd-1", WorkerID: "w1", Status: "completed",
		Payload: commandPayload(t, task.ID),
	}}, zap.NewNop())

	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.Status != model.DiffManifestCompleted {
		t.Fatalf("status = %s, want completed", got.Status)
	}
	if got.AttrsLines != 42 || got.AttrsPath != "/w/attrs.tsv" {
		t.Fatalf("result not applied: lines=%d path=%q", got.AttrsLines, got.AttrsPath)
	}
}

// A result whose event has not arrived carries no data. Applying it would zero
// the task; the sweep must wait for the next pass instead.
func TestHandleInsightCommandsWaitsForMissingResultEvent(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	worker := connectedWorker()
	exec := &recordingOutcomeExecutor{outcome: store.AgentCommandOutcome{
		Status: "completed", Complete: false, AwaitingResultEvent: true,
	}}
	s := newResumeSweepServer(t, task, worker)
	s.AgentCommands = exec

	s.handleInsightCommands(context.Background(), task, worker, []store.AgentCommand{{
		CommandID: "cmd-1", WorkerID: "w1", Status: "completed",
		Payload: commandPayload(t, task.ID),
	}}, zap.NewNop())

	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.Status != model.DiffManifestAttributing {
		t.Fatalf("status = %s, want attributing", got.Status)
	}
	if got.AttrsLines != 0 {
		t.Fatalf("applied a zero-value result: lines=%d", got.AttrsLines)
	}
}

// executed=false means the Agent did not run the phase at all. That must leave
// the task untouched, never write zeros onto it.
func TestHandleInsightCommandsIgnoresSkippedExecution(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	worker := connectedWorker()
	exec := &recordingOutcomeExecutor{outcome: store.AgentCommandOutcome{
		Status:   "completed",
		Complete: true,
		ResultData: mustJSON(t, &agentv1.DiffManifestResult{
			Executed: proto.Bool(false),
		}),
	}}
	s := newResumeSweepServer(t, task, worker)
	s.AgentCommands = exec

	s.handleInsightCommands(context.Background(), task, worker, []store.AgentCommand{{
		CommandID: "cmd-1", WorkerID: "w1", Status: "completed",
		Payload: commandPayload(t, task.ID),
	}}, zap.NewNop())

	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.Status == model.DiffManifestCompleted {
		t.Fatal("a skipped execution completed the task")
	}
}

// The dispatch claim must be atomic: only one contender may win.
func TestClaimInsightDispatchIsExclusive(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	s := newResumeSweepServer(t, task, connectedWorker())

	first := task.AttrsDispatchVersion
	ok, err := s.Store.ClaimDiffManifestAttrsDispatch(context.Background(), task.ID, first, time.Now().UTC())
	if err != nil || !ok {
		t.Fatalf("first claim = %v, %v; want true", ok, err)
	}
	ok, err = s.Store.ClaimDiffManifestAttrsDispatch(context.Background(), task.ID, first, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("second claim with the same expected version succeeded; the fence does not hold")
	}
	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.AttrsDispatchVersion != first+1 {
		t.Fatalf("version = %d, want %d", got.AttrsDispatchVersion, first+1)
	}
}

// Resurrecting a finished task would be worse than leaving it alone.
func TestClaimInsightDispatchRejectsTerminalTask(t *testing.T) {
	task := runningExportTask(model.DiffManifestCompleted)
	s := newResumeSweepServer(t, task, connectedWorker())

	ok, err := s.Store.ClaimDiffManifestAttrsDispatch(
		context.Background(), task.ID, task.AttrsDispatchVersion, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("claimed a completed task")
	}
}

// isResumableAttrsError separates "retry later" from "this will never work".
func TestIsResumableAttrsError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"deadline", context.DeadlineExceeded, true},
		// A user cancel owns its own status transition; retrying it would fight
		// the cancel path.
		{"canceled", context.Canceled, false},
		{"agent restart", errText("job_interrupted: agent_restart"), true},
		{"result lost", errText("ERROR_CODE_RESULT_LOST"), true},
		// Read as transient, but equally what a revoked permission or an unmounted
		// path looks like. Retrying these delays a real failure by 18h.
		{"unavailable", errText("rpc error: code = Unavailable"), false},
		{"connection refused", errText("connection refused"), false},
		{"bad argument", errText("unsupported export attribute"), false},
		{"missing manifest", errText("manifest not found"), false},
	}
	for _, tc := range cases {
		if got := isResumableAttrsError(tc.err); got != tc.want {
			t.Fatalf("%s: isResumableAttrsError = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// applyAttrsResult is shared by the normal path and the takeover path, so it must
// map every field the list page reads.
func TestApplyAttrsResultMapsEveryReportedField(t *testing.T) {
	task := &model.DiffManifestTask{ListType: model.DiffManifestListTypeAll}
	result := &agentv1.DiffManifestResult{
		AttrsPath: "/w/a.tsv", AttrsLines: 7, AttrsBytes: 100,
		HashBytes: 55, HashErrors: 1, AttrsMissing: 2, AttrsSkipped: 3,
		FilesPath: "/w/f.txt",
		Resumed:   true, ResumedFromRow: 4000, ResumeReason: "",
	}
	(&Server{}).applyAttrsResult(task, result)

	if task.AttrsPath != "/w/a.tsv" || task.AttrsLines != 7 || task.AttrsBytes != 100 {
		t.Fatalf("attrs fields = %q/%d/%d", task.AttrsPath, task.AttrsLines, task.AttrsBytes)
	}
	if task.HashBytes != 55 || task.HashErrors != 1 {
		t.Fatalf("hash fields = %d/%d", task.HashBytes, task.HashErrors)
	}
	if task.AttrsMissing != 2 || task.AttrsSkipped != 3 {
		t.Fatalf("skip fields = %d/%d", task.AttrsMissing, task.AttrsSkipped)
	}
	// DifferenceLines is the file count the list page shows for an export.
	if task.DifferenceLines != 7 {
		t.Fatalf("difference lines = %d, want 7", task.DifferenceLines)
	}
	if !task.AttrsResumed || task.AttrsResumedRow != 4000 {
		t.Fatalf("resume fields = %v/%d", task.AttrsResumed, task.AttrsResumedRow)
	}
}

// file_list has no listing stage, so the attrs phase is the ONLY source of the
// source file count. Missing this made the list page show zero files.
func TestApplyAttrsResultFillsSourceLinesForFileList(t *testing.T) {
	task := &model.DiffManifestTask{ListType: model.DiffManifestListTypeFiles}
	(&Server{}).applyAttrsResult(task, &agentv1.DiffManifestResult{AttrsLines: 9})
	if task.SourceLines != 9 {
		t.Fatalf("source lines = %d, want 9", task.SourceLines)
	}
}

type errText string

func (e errText) Error() string { return string(e) }

func mustJSON(t *testing.T, message *agentv1.DiffManifestResult) []byte {
	t.Helper()
	body, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// recordingOutcomeExecutor answers Outcome with a fixed value and records whether
// anything was dispatched.
type recordingOutcomeExecutor struct {
	outcome store.AgentCommandOutcome
	calls   int
}

func (r *recordingOutcomeExecutor) Execute(context.Context, string, string, string, *agentv1.Command) (store.AgentCommandOutcome, error) {
	r.calls++
	return store.AgentCommandOutcome{}, nil
}

func (r *recordingOutcomeExecutor) Outcome(context.Context, string) (store.AgentCommandOutcome, error) {
	return r.outcome, nil
}

// The sweep must not touch two-sided diff tasks: re-dispatching one through the
// export pipeline would re-list only the source and skip the comparison.
func TestInsightSweepIgnoresTwoSidedDiffTasks(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	task.DestinationWorkerID = "w2" // marks a diff task
	s := newResumeSweepServer(t, task, connectedWorker())

	s.sweepOneInsightTask(context.Background(), task)

	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.Status != model.DiffManifestAttributing {
		t.Fatalf("status = %s, want attributing (diff tasks are out of scope)", got.Status)
	}
	if got.AttrsResumeAttempts != 0 {
		t.Fatalf("attempts = %d, want 0", got.AttrsResumeAttempts)
	}
}

// A completed LISTING command must never be taken over as an attrs result.
//
// The two phases return different messages. Decoding a DiffInventoryResult into a
// DiffManifestResult "succeeds" (encoding/json ignores unknown fields) and yields
// zeros, so the task would be marked completed with 0 files while the real
// 30M-row inventory is discarded -- and the task is terminal, so there is no retry.
func TestHandleInsightDoesNotTakeOverListingResult(t *testing.T) {
	task := runningExportTask(model.DiffManifestListing)
	task.SourceRawPath = "" // listing never finished
	worker := connectedWorker()
	exec := &recordingOutcomeExecutor{outcome: store.AgentCommandOutcome{
		Status:   "completed",
		Complete: true,
		// The inventory result shape: local_path/lines, no attrs fields at all.
		ResultData: []byte(`{"local_path":"/w/inventory.raw.txt","lines":30000000}`),
	}}
	s := newResumeSweepServer(t, task, worker)
	s.AgentCommands = exec

	s.handleInsightCommands(context.Background(), task, worker, []store.AgentCommand{{
		CommandID: "cmd-list", WorkerID: "w1", Status: "completed",
		Payload: inventoryPayload(t, task.ID),
	}}, zap.NewNop())

	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.Status == model.DiffManifestCompleted {
		t.Fatal("took over a listing result as an attrs result: task completed with 0 files")
	}
	if got.AttrsLines != 0 || got.AttrsPath != "" {
		t.Fatalf("wrote listing data into attrs fields: lines=%d path=%q", got.AttrsLines, got.AttrsPath)
	}
}

// A completed "executed=false" skip must not stop the search for a usable result.
//
// This is the sequence that stranded tasks forever: a competing dispatch leaves a
// newer skip beside the real result, and stopping at the first completed command
// means the real one is never collected -- every later pass sees "completed" and
// returns again.
func TestHandleInsightSkipsPastUnusableResultToRealOne(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	worker := connectedWorker()
	now := time.Now().UTC()
	exec := &sequenceOutcomeExecutor{outcomes: map[string]store.AgentCommandOutcome{
		// Newer: the skip.
		"cmd-skip": {Status: "completed", Complete: true,
			ResultData: mustResultJSON(t, &agentv1.DiffManifestResult{Executed: proto.Bool(false)})},
		// Older: the real result.
		"cmd-real": {Status: "completed", Complete: true,
			ResultData: mustResultJSON(t, &agentv1.DiffManifestResult{
				Executed: proto.Bool(true), AttrsLines: 77, AttrsPath: "/w/a.tsv", FilesPath: "/w/f.txt",
			})},
	}}
	s := newResumeSweepServer(t, task, worker)
	s.AgentCommands = exec

	s.handleInsightCommands(context.Background(), task, worker, []store.AgentCommand{
		{CommandID: "cmd-skip", WorkerID: "w1", Status: "completed", CreatedAt: now, Payload: attrsPayload(t, task.ID)},
		{CommandID: "cmd-real", WorkerID: "w1", Status: "completed", CreatedAt: now.Add(-time.Minute), Payload: attrsPayload(t, task.ID)},
	}, zap.NewNop())

	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.Status != model.DiffManifestCompleted {
		t.Fatalf("status = %s, want completed (the usable result was never collected)", got.Status)
	}
	if got.AttrsLines != 77 {
		t.Fatalf("attrs lines = %d, want 77", got.AttrsLines)
	}
}

// "Most recent" must mean most recent by time, not by command id: those are random
// UUIDs, so ordering by them picks an arbitrary row.
func TestClassifyInsightOrdersByCreatedAtNotUUID(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	early := time.Now().UTC().Add(-time.Hour)
	late := time.Now().UTC()
	state := classifyInsightCommands(task, []store.AgentCommand{
		// Lexicographically larger id but OLDER timestamp.
		{CommandID: "zzz", WorkerID: "w1", Status: "completed", CreatedAt: early, Payload: attrsPayload(t, task.ID)},
		{CommandID: "aaa", WorkerID: "w1", Status: "completed", CreatedAt: late, Payload: attrsPayload(t, task.ID)},
	})
	if len(state.completed) != 2 {
		t.Fatalf("completed = %d, want 2", len(state.completed))
	}
	if state.completed[0].CommandID != "aaa" {
		t.Fatalf("newest = %q, want aaa (ordered by CreatedAt, not by id)", state.completed[0].CommandID)
	}
}

func mustResultJSON(t *testing.T, result *agentv1.DiffManifestResult) []byte {
	t.Helper()
	body, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// sequenceOutcomeExecutor returns a different outcome per command id.
type sequenceOutcomeExecutor struct {
	outcomes map[string]store.AgentCommandOutcome
	calls    int
}

func (s *sequenceOutcomeExecutor) Execute(context.Context, string, string, string, *agentv1.Command) (store.AgentCommandOutcome, error) {
	s.calls++
	return store.AgentCommandOutcome{}, nil
}

func (s *sequenceOutcomeExecutor) Outcome(_ context.Context, commandID string) (store.AgentCommandOutcome, error) {
	if outcome, ok := s.outcomes[commandID]; ok {
		return outcome, nil
	}
	return store.AgentCommandOutcome{}, nil
}

// A finished command whose result event is still in flight must NOT trigger a
// re-dispatch.
//
// The Agent deletes its parts and checkpoint when the phase succeeds, so the retry
// would restart from zero -- a 2.3h pass thrown away because the result event was a
// few hundred milliseconds late -- and then the next sweep would collect the
// original result anyway.
func TestHandleInsightWaitsInsteadOfRedispatchingForInFlightResult(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	worker := connectedWorker()
	exec := &recordingOutcomeExecutor{outcome: store.AgentCommandOutcome{
		Status: "completed", Complete: false, AwaitingResultEvent: true,
	}}
	s := newResumeSweepServer(t, task, worker)
	s.AgentCommands = exec

	s.handleInsightCommands(context.Background(), task, worker, []store.AgentCommand{{
		CommandID: "cmd-1", WorkerID: "w1", Status: "completed",
		Payload: attrsPayload(t, task.ID),
	}}, zap.NewNop())

	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.AttrsResumeAttempts != 0 {
		t.Fatalf("attempts = %d, want 0: a result in flight must not be re-dispatched",
			got.AttrsResumeAttempts)
	}
	if got.Status != model.DiffManifestAttributing {
		t.Fatalf("status = %s, want attributing", got.Status)
	}
}

// A finished listing result must be collected, not thrown away.
//
// The raw manifest is already on the Worker. Re-dispatching the full pipeline
// re-walks the whole tree to reproduce a file that exists -- minutes to hours for
// millions of entries -- and listing has no Agent-side (job, phase) lock, so a
// second runner would walk it concurrently.
func TestHandleInsightCollectsFinishedInventoryResult(t *testing.T) {
	task := runningExportTask(model.DiffManifestListing)
	task.SourceRawPath = ""
	worker := connectedWorker()
	exec := &recordingOutcomeExecutor{outcome: store.AgentCommandOutcome{
		Status:   "completed",
		Complete: true,
		ResultData: mustMarshal(t, &agentv1.DiffInventoryResult{
			LocalPath: "/w/inventory.raw.txt", Lines: 3000000, RawBytes: 90000000,
		}),
	}}
	s := newResumeSweepServer(t, task, worker)
	s.AgentCommands = exec

	s.handleInsightCommands(context.Background(), task, worker, []store.AgentCommand{{
		CommandID: "cmd-list", WorkerID: "w1", Status: "completed",
		Payload: inventoryPayload(t, task.ID),
	}}, zap.NewNop())

	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.SourceRawPath != "/w/inventory.raw.txt" {
		t.Fatalf("source_raw_path = %q, want the collected inventory path", got.SourceRawPath)
	}
	if got.SourceLines != 3000000 {
		t.Fatalf("source_lines = %d, want 3000000", got.SourceLines)
	}
	// The task must move on to attrs, not stay in listing.
	if got.Status == model.DiffManifestListing {
		t.Fatal("task stayed in listing; the next dispatch would re-walk the tree")
	}
}

// A pasted selection must be recovered from the original command payload: it is
// never stored in a task column, so a re-dispatch that does not read it back hands
// the Agent neither a selection nor a manifest path.
func TestRecoverInlineSelectionFromCommandPayload(t *testing.T) {
	task := runningExportTask(model.DiffManifestListing)
	// recoverInlineSelection reads commands from the store, which the memory store
	// does not model, so the payload parsing is exercised directly.
	payload := mustMarshal(t, &agentv1.Command{Action: &agentv1.Command_BuildDiffInventory{
		BuildDiffInventory: &agentv1.BuildDiffInventory{
			JobId: task.ID, Phase: agentcontract.DiffInventoryPhaseMaterialize,
			SelectionPaths: []string{"a.txt", "b.txt"},
		},
	}})
	command := store.AgentCommand{CommandID: "cmd", WorkerID: "w1", Status: "pending", Payload: payload}
	envelope, ok := decodeCommandEnvelope(&command)
	if !ok {
		t.Fatal("could not decode the stored command")
	}
	got := envelope.GetBuildDiffInventory().GetSelectionPaths()
	if len(got) != 2 || got[0] != "a.txt" || got[1] != "b.txt" {
		t.Fatalf("selection = %v, want [a.txt b.txt]", got)
	}
	if !isInventoryPhaseCommand(&command) {
		t.Fatal("materialize command not recognised as an inventory command")
	}
}

// A task left in "pending" must be visible to the resume sweep.
//
// A task row is INSERTed as pending and only becomes listing when its runner
// goroutine starts. A crash in that window leaves a row that no runner will ever
// touch -- and excluding pending made exactly that case the one the sweep could not
// see. This asserts the classification rather than driving a dispatch, because a
// dispatch needs a live pipeline behind it.
func TestInsightResumableStatuses(t *testing.T) {
	resumable := []model.DiffManifestStatus{
		model.DiffManifestPending,
		model.DiffManifestListing,
		model.DiffManifestAttributing,
	}
	for _, status := range resumable {
		if !model.IsAttrsResumableStatus(status) {
			t.Fatalf("%s must be resumable", status)
		}
	}
	for _, status := range []model.DiffManifestStatus{
		model.DiffManifestSorting, model.DiffManifestComparing,
		model.DiffManifestCompleted, model.DiffManifestFailed,
		model.DiffManifestCanceling, model.DiffManifestCanceled,
	} {
		if model.IsAttrsResumableStatus(status) {
			t.Fatalf("%s must NOT be resumable", status)
		}
	}
}

// The sweep's store query must return pending tasks, or the guard above never sees
// one.
func TestListNonTerminalDiffManifestTasksIncludesPending(t *testing.T) {
	task := runningExportTask(model.DiffManifestPending)
	st := store.NewMemory()
	if err := st.CreateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	tasks, err := st.ListNonTerminalDiffManifestTasks(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 1 || tasks[0].ID != task.ID {
		t.Fatalf("pending task missing from the sweep query: %v", tasks)
	}
}

// The attribute pass reports absolute counters; the view turns them into a
// percentage only when it has a denominator.
func TestManifestProgressPct(t *testing.T) {
	cases := []struct {
		name   string
		task   *model.DiffManifestTask
		kind   string
		expect int
	}{
		{"completed is 100", &model.DiffManifestTask{Status: model.DiffManifestCompleted, SourceLines: 100, AttrsRowsDone: 100}, "export", 100},
		{"halfway", &model.DiffManifestTask{Status: model.DiffManifestAttributing, SourceLines: 1000, AttrsRowsDone: 250}, "export", 25},
		{"no rows yet", &model.DiffManifestTask{Status: model.DiffManifestAttributing, SourceLines: 1000}, "export", 0},
		// All rows written but still merging/archiving: a bar at 100% would be
		// indistinguishable from a hang.
		{"all rows but not completed", &model.DiffManifestTask{Status: model.DiffManifestAttributing, SourceLines: 1000, AttrsRowsDone: 1000}, "export", 99},
		{"overshoot is still 99", &model.DiffManifestTask{Status: model.DiffManifestAttributing, SourceLines: 1000, AttrsRowsDone: 1001}, "export", 99},
		// file_list never runs the listing stage, so the total is unknown until the
		// pass ends. Reporting 0% would be the same lie the static label told.
		{"no denominator", &model.DiffManifestTask{Status: model.DiffManifestAttributing, AttrsRowsDone: 500}, "export", 0},
		{"diff has no percentage yet", &model.DiffManifestTask{Status: model.DiffManifestAttributing, SourceLines: 100, AttrsRowsDone: 50}, "diff", 0},
	}
	for _, tc := range cases {
		if got := manifestProgressPct(tc.task, tc.kind); got != tc.expect {
			t.Fatalf("%s: pct = %d, want %d", tc.name, got, tc.expect)
		}
	}
}

// A progress sample for the destination side of a diff must not be applied to the
// task's counters: both sides share a job id, so they would fight over one
// denominator.
func TestHandleAttrsProgressPersistsOnlyTheExportSide(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	s := newResumeSweepServer(t, task, connectedWorker())

	s.HandleAttrsProgress(&agentv1.AttrsProgress{
		JobId: task.ID, OutPrefix: agentcontract.OutPrefixSource, RowsDone: 700, PathsRows: 3,
	})
	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.AttrsRowsDone != 700 || got.AttrsPathsRows != 3 {
		t.Fatalf("progress not recorded: rows=%d paths=%d", got.AttrsRowsDone, got.AttrsPathsRows)
	}

	s.HandleAttrsProgress(&agentv1.AttrsProgress{
		JobId: task.ID, OutPrefix: agentcontract.OutPrefixDestinationBoth, RowsDone: 9999, PathsRows: 99,
	})
	got, _ = s.Store.GetDiffManifestTask(task.ID)
	if got.AttrsRowsDone != 700 {
		t.Fatalf("a different side overwrote the counters: rows=%d", got.AttrsRowsDone)
	}
}

// Progress is monotonic: a reordered or duplicated sample must not walk the bar
// backwards.
func TestHandleAttrsProgressIsMonotonic(t *testing.T) {
	task := runningExportTask(model.DiffManifestAttributing)
	s := newResumeSweepServer(t, task, connectedWorker())

	for _, rows := range []uint64{500, 900, 700, 1200} {
		s.HandleAttrsProgress(&agentv1.AttrsProgress{
			JobId: task.ID, OutPrefix: agentcontract.OutPrefixSource, RowsDone: rows,
		})
	}
	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.AttrsRowsDone != 1200 {
		t.Fatalf("rows = %d, want the maximum (1200)", got.AttrsRowsDone)
	}
}

// A sample arriving after the task finished must not resurrect counters.
func TestHandleAttrsProgressIgnoresTerminalTask(t *testing.T) {
	task := runningExportTask(model.DiffManifestCompleted)
	s := newResumeSweepServer(t, task, connectedWorker())

	s.HandleAttrsProgress(&agentv1.AttrsProgress{
		JobId: task.ID, OutPrefix: agentcontract.OutPrefixSource, RowsDone: 5000,
	})
	got, _ := s.Store.GetDiffManifestTask(task.ID)
	if got.AttrsRowsDone != 0 {
		t.Fatalf("progress applied to a completed task: rows=%d", got.AttrsRowsDone)
	}
}

// The command payload ages out after insightCommandLookback, but the create path
// persists the same raw list in the task row. A Worker that has been offline
// longer than the lookback must still be resumed, not failed as unrecoverable.
func TestRecoverInlineSelectionFallsBackToStoredSelection(t *testing.T) {
	task := runningExportTask(model.DiffManifestListing)
	task.SelectionPathCount = 3
	s := newResumeSweepServer(t, nil, nil)
	if err := s.Store.CreateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	if err := s.Store.SetDiffManifestSelectionPaths(context.Background(), task.ID, []string{"a.txt", "b.txt", "c.txt"}); err != nil {
		t.Fatal(err)
	}

	// The memory store models no agent_commands, which is the same shape an aged-out
	// command leaves behind: the payload lookup finds nothing.
	got, ok, err := s.recoverInlineSelection(context.Background(), task)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("stored selection was not used as a fallback")
	}
	if len(got) != 3 || got[2] != "c.txt" {
		t.Fatalf("selection = %v, want the stored three paths", got)
	}
}

// With neither source available the task really is unrecoverable.
func TestRecoverInlineSelectionWithoutEitherSource(t *testing.T) {
	task := runningExportTask(model.DiffManifestListing)
	st := store.NewMemory()
	if err := st.CreateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	s := newResumeSweepServer(t, task, nil)
	if _, ok, err := s.recoverInlineSelection(context.Background(), task); err != nil || ok {
		t.Fatal("an empty command table and an empty selection must not report success")
	}
}

// selectionErrStore makes the stored-selection read fail, to pin how the sweep
// distinguishes "not found" from "the database is unhappy".
type selectionErrStore struct {
	*store.Memory
	selectionErr error
}

func (s selectionErrStore) GetDiffManifestSelectionPaths(context.Context, string) ([]string, error) {
	return nil, s.selectionErr
}

// A store error must NOT be reported as "unrecoverable": the caller logs it and
// lets the next sweep retry, instead of permanently failing a recoverable task.
func TestRecoverInlineSelectionReportsStoreFailure(t *testing.T) {
	task := runningExportTask(model.DiffManifestListing)
	task.SelectionPathCount = 2
	st := store.NewMemory()
	if err := st.CreateDiffManifestTask(task); err != nil {
		t.Fatal(err)
	}
	s := &Server{Store: selectionErrStore{Memory: st, selectionErr: errors.New("connection reset")}}

	_, ok, err := s.recoverInlineSelection(context.Background(), task)
	if ok {
		t.Fatal("a failed lookup must not report success")
	}
	if err == nil {
		t.Fatal("a failed lookup must be reported as an error, not as not-found")
	}
}

// Live progress counts every TSV row (status rows included); the final counter
// must count files. Left as a maximum, a finished task reported 16 rows over a
// 10-line list, so anything dividing by source_lines saw 160%.
func TestApplyAttrsResultNormalisesRowsToFiles(t *testing.T) {
	task := &model.DiffManifestTask{
		ListType:       model.DiffManifestListTypeFiles,
		AttrsRowsDone:  16,
		AttrsPathsRows: 16,
	}
	(&Server{}).applyAttrsResult(task, &agentv1.DiffManifestResult{AttrsLines: 10})
	if task.AttrsRowsDone != 10 || task.AttrsPathsRows != 10 {
		t.Fatalf("rows=%d paths=%d, want 10/10", task.AttrsRowsDone, task.AttrsPathsRows)
	}
}
