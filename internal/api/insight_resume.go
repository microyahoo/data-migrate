package api

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protojson"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

// This file owns recovery for data-insight manifest tasks whose runner is gone.
//
// The pipeline for an export manifest is a goroutine inside runExportManifestTask.
// If that process dies -- a Server restart, a primary handover -- the goroutine
// disappears but the task row does not: it stays in "listing" or "attributing"
// forever, and nothing else ever touches it. There is no timeout on the row and no
// sweep for it (sweepOrphanedManifestImports only covers ListTasks), so the user
// watches a progress bar that will never move again.
//
// The sweep below is the fix. It is deliberately NOT a blanket "retry the task"
// loop, because the interesting case is not a dead task -- it is a task that
// FINISHED while the Server was not looking. The delivery layer re-sends an
// in-flight command after any Agent reconnect, so on a Server restart the usual
// outcome is:
//
//	Agent finished the work, emitted the result event, the event landed in
//	shard_events, and the new primary simply never read it.
//
// Re-dispatching in that state would throw away a completed 12-minute pass. So the
// sweep classifies first (see sweepOneInsightTask) and only re-dispatches when
// there is genuinely nothing to collect.
//
// Two rules keep the classification honest, and both were learned the hard way:
//
//  1. Only ATTRS-phase commands may be taken over. A completed build_diff_inventory
//     result is a DiffInventoryResult; decoding it into a DiffManifestResult
//     "succeeds" (encoding/json ignores unknown fields) and yields zeros, so the
//     task would complete with 0 files and the real inventory would be discarded.
//  2. A completed command whose result says executed=false is NOT a result. The
//     Agent returns that when another execution already holds the (job, phase)
//     lock. Treating it as final strands the task forever, because every later
//     pass sees "completed" and stops. The sweep must look for a usable completed
//     command, and re-dispatch when none exists.

const (
	// insightResumeSweepInterval is how often the sweep runs. A stuck task is not
	// urgent to the second: the work it guards takes minutes to hours, and a
	// shorter interval only adds database load.
	insightResumeSweepInterval = 5 * time.Minute
	// insightTakeoverWaitRounds bounds how many consecutive sweeps may report
	// "the result event is on its way" before the task is failed. Without it a
	// lost result event kept a task in attributing forever: the sweep saw the
	// same in-flight command every five minutes and waited again.
	insightTakeoverWaitRounds = 3

	// insightSweepStartupDelay lets the first pass run soon after the process
	// starts, instead of leaving a task stranded for a full interval.
	insightSweepStartupDelay = 30 * time.Second

	// insightWorkerOfflineGrace is how long a Worker must be unreachable before the
	// sweep says so. It has to exceed one reconnect backoff (ReconnectMax is 10s) by
	// a wide margin, so a brief network blip never looks like an outage.
	insightWorkerOfflineGrace = 30 * time.Minute

	// insightWorkerGoneAfter is when an unreachable Worker's tasks are written off.
	// This is a SERVER-side constant and is NOT the Agent's attr_resume_max_age:
	// that one answers "is this checkpoint still trustworthy" (a local judgement),
	// this one answers "is the task still recoverable" (an orchestration judgement).
	insightWorkerGoneAfter = 48 * time.Hour

	// maxInsightResumeAttempts bounds re-dispatches. The delivery layer's
	// retry_count cannot: every Agent reconnect resets it to zero, so a task that
	// fails the same way every time would retry forever.
	maxInsightResumeAttempts = 3

	// insightCommandLookback bounds the command scan.
	//
	// 24h, not 72h: the attrs budget is 6h and the resume attempt cap is 3, so a
	// task older than a day has already exhausted every path here. The window
	// matters because the job-id filter is a JSONB extraction, which cannot use the
	// index -- every row in the window is parsed. On a Worker that also serves shard
	// traffic, 72h can mean tens of thousands of rows per task examined, one task at
	// a time, once per sweep tick.
	insightCommandLookback = 24 * time.Hour
)

// runInsightResumeSweep is a leader-only loop.
//
// It is started from StartBackground, which is scoped to the leader lease, so a
// standby replica never runs it -- and that matters: the "no in-process runner"
// test is a per-process map, so a standby would see every task as orphaned and
// re-dispatch all of them at once.
func (s *Server) runInsightResumeSweep(ctx context.Context) {
	// One pass shortly after start: a task orphaned by the previous process is
	// most likely to be found right now, and waiting a full interval leaves the
	// user staring at a frozen progress bar for no reason.
	timer := time.NewTimer(insightSweepStartupDelay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return
	case <-timer.C:
		s.sweepStaleInsightManifests(ctx)
	}

	ticker := time.NewTicker(insightResumeSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sweepStaleInsightManifests(ctx)
		}
	}
}

// sweepStaleInsightManifests performs one pass.
func (s *Server) sweepStaleInsightManifests(ctx context.Context) {
	tasks, err := s.Store.ListNonTerminalDiffManifestTasks(ctx)
	if err != nil {
		s.log().Warn("insight resume sweep: list tasks failed", logging.Err(err))
		return
	}
	for _, task := range tasks {
		if err := ctx.Err(); err != nil {
			return
		}
		s.sweepOneInsightTask(ctx, task)
	}
}

// insightDispatchState is what the sweep learned about one task's commands.
type insightDispatchState struct {
	// active is true when some command for this job is still deliverable or
	// executing: the delivery layer is driving the task, so the sweep must not.
	active bool
	// completed holds the attrs-phase commands that finished, newest first.
	completed []store.AgentCommand
	// failed holds the attrs-phase commands that ended in failure, newest first.
	failed []store.AgentCommand
	// inventoryCompleted is true when an inventory (listing) command finished and
	// nobody collected it. That is not a takeover (see the file comment), but it
	// does tell the sweep there is nothing to wait for.
	inventoryCompleted bool
}

// sweepOneInsightTask classifies one task and acts on it.
func (s *Server) sweepOneInsightTask(ctx context.Context, task *model.DiffManifestTask) {
	if task == nil {
		return
	}
	// pending is included on purpose: a task is INSERTed as pending and only becomes
	// listing once its runner starts. A crash in that window leaves a row no runner
	// will ever touch, and leaving it out would make it permanently invisible to the
	// sweep that exists to find exactly that.
	switch task.Status {
	case model.DiffManifestPending, model.DiffManifestListing, model.DiffManifestAttributing:
	default:
		return
	}
	// A task this process is driving needs nothing. This is the check that must not
	// run on a standby: manifestImports is per-process, so a standby sees an empty
	// map and would classify every live task as orphaned.
	if _, running := s.manifestImports.Load(task.ID); running {
		return
	}
	if task.SourceWorkerID == "" {
		return
	}
	// Export manifests only. A two-sided diff task records a destination Worker;
	// re-dispatching one through the export pipeline would re-list the source and
	// skip the comparison entirely, producing a "result" missing half its meaning.
	if task.DestinationWorkerID != "" {
		return
	}
	log := logging.FromContextWithOf(ctx, s.log(), logging.LogContext{TaskID: task.ID})

	worker, ok := s.Store.GetWorker(task.SourceWorkerID)
	if !ok {
		s.failUnrecoverableInsightTask(ctx, task, task.SourceWorkerID, "记录已不存在", log)
		return
	}
	if worker.ConnectionState != "connected" {
		// A zero LastSeen means "not recorded", not "55 years ago". Treating it as
		// an age would fail every task whose Worker has never checked in -- exactly
		// the task a user just created and is waiting on.
		var offlineFor time.Duration
		if !worker.LastSeen.IsZero() {
			offlineFor = time.Since(worker.LastSeen)
		}
		if offlineFor > insightWorkerGoneAfter {
			s.failUnrecoverableInsightTask(ctx, task, worker.ID, offlineFor.String(), log)
			return
		}
		if offlineFor > insightWorkerOfflineGrace {
			log.Warn("insight task: pinned worker is offline; waiting for it to return",
				zap.String("worker_id", worker.ID),
				zap.Duration("offline_for", offlineFor))
		}
		// The checkpoint lives on that Worker's disk. No other Worker can resume it,
		// and re-dispatching elsewhere would restart from zero.
		return
	}

	// A pending task has never been dispatched: the status only becomes listing
	// inside the runner goroutine. Querying its commands can only return rows whose
	// job id matches by accident, and the JSONB filter would still cost a full scan
	// of the Worker's window to prove it. Skip straight to the dispatch decision.
	if task.Status == model.DiffManifestPending {
		s.handleInsightCommands(ctx, task, worker, nil, log)
		return
	}
	commands, err := s.Store.ListAgentCommandsForWorker(ctx, store.ListAgentCommandsForWorkerParams{
		WorkerID: task.SourceWorkerID,
		JobID:    task.ID,
		Since:    time.Now().UTC().Add(-insightCommandLookback),
	})
	if err != nil {
		log.Warn("insight resume: list commands failed", logging.Err(err))
		return
	}
	s.handleInsightCommands(ctx, task, worker, commands, log)
}

// handleInsightCommands is the decision half of the sweep, split out so it can be
// exercised without a command store.
func (s *Server) handleInsightCommands(
	ctx context.Context,
	task *model.DiffManifestTask,
	worker *model.Worker,
	commands []store.AgentCommand,
	log *zap.Logger,
) {
	state := classifyInsightCommands(task, commands)
	if state.active {
		// Delivery layer owns it. Do nothing.
		return
	}

	// Take over the newest completed attrs command that actually produced a
	// result. Iterating (rather than looking only at the newest) matters: a
	// competing dispatch can leave a newer "executed=false" skip beside the real
	// result, and stopping at the skip would strand the task forever.
	for i := range state.completed {
		switch s.takeOverCompletedInsightCommand(ctx, task, worker, &state.completed[i], log) {
		case takeoverApplied:
			s.clearInsightTakeoverWait(task.ID)
			return
		case takeoverWaiting:
			// A result is on its way. Re-dispatching now would restart a finished
			// pass from zero, because the Agent deletes its checkpoint on success.
			//
			// "On its way" cannot be forever: a result event that never arrives
			// (an older Agent that writes no payload, or one dropped in transit)
			// would otherwise re-enter this branch every sweep and strand the
			// task in attributing, which is the state this whole pass exists to
			// remove.
			if rounds := s.noteInsightTakeoverWait(task.ID); rounds > insightTakeoverWaitRounds {
				s.failUnrecoverableInsightTask(ctx, task, worker.ID,
					fmt.Sprintf("结果事件在 %d 轮内始终未送达", rounds-1), log)
				return
			}
			log.Info("insight resume: result event still in flight; waiting",
				zap.String("command_id", state.completed[i].CommandID))
			return
		}
	}

	// A finished LISTING result is not an attrs result, but it does carry the raw
	// manifest path. Collecting it skips a re-walk of the whole tree; leaving it
	// uncollected re-lists millions of entries to reproduce a file that already
	// exists on the Worker.
	if state.inventoryCompleted {
		if refreshed := s.takeOverCompletedInventory(ctx, task, worker, commands, log); refreshed != nil {
			task = refreshed
		}
	}

	// Nothing collectable. Decide whether to retry.
	// No command row at all: the Server died before persisting one, or the row was
	// cleaned up. Re-dispatch.
	if len(commands) == 0 {
		s.redispatchInsightTask(ctx, task, worker, log)
		return
	}
	if len(state.failed) > 0 && task.AttrsResumeAttempts >= maxInsightResumeAttempts {
		s.failExhaustedInsightTask(ctx, task, log)
		return
	}
	s.redispatchInsightTask(ctx, task, worker, log)
}

// classifyInsightCommands buckets the commands that belong to this job.
//
// Pure: same commands in, same classification out, so the sweep and its tests
// cannot disagree about what "active" means.
func classifyInsightCommands(task *model.DiffManifestTask, commands []store.AgentCommand) insightDispatchState {
	var state insightDispatchState
	for i := range commands {
		command := commands[i]
		if jobID, ok := insightCommandJobID(&command); !ok || jobID != task.ID {
			continue
		}
		attrs := isAttrsPhaseCommand(&command)
		switch agentcontract.CommandState(command.Status) {
		case agentcontract.CommandCompleted:
			if attrs {
				state.completed = insertByCreatedAtDesc(state.completed, command)
			} else {
				state.inventoryCompleted = true
			}
		case agentcontract.CommandFailed, agentcontract.CommandExpired:
			if attrs {
				state.failed = insertByCreatedAtDesc(state.failed, command)
			}
		default:
			// pending / sent / acked / executing / unknown: still the delivery
			// layer's business. Inventory and attrs alike, because either one
			// running means the pipeline is alive.
			state.active = true
		}
	}
	return state
}

// insertByCreatedAtDesc keeps a short list ordered newest-first.
//
// Ordering by CreatedAt, not CommandID: command ids are random UUIDs, so comparing
// them picks an arbitrary row and a takeover could collect a superseded skip
// result instead of the real one.
func insertByCreatedAtDesc(list []store.AgentCommand, command store.AgentCommand) []store.AgentCommand {
	index := len(list)
	for i := range list {
		if command.CreatedAt.After(list[i].CreatedAt) {
			index = i
			break
		}
	}
	list = append(list, store.AgentCommand{})
	copy(list[index+1:], list[index:])
	list[index] = command
	return list
}

// insightCommandJobID extracts the job id from a diff-manifest command payload.
//
// agent_commands records resource_id = the WORKER id for worker-scoped commands,
// not the task id, and nothing else reads those columns. Parsing the payload keeps
// that meaning intact.
func insightCommandJobID(command *store.AgentCommand) (string, bool) {
	envelope, ok := decodeCommandEnvelope(command)
	if !ok {
		return "", false
	}
	if manifest := envelope.GetBuildDiffManifest(); manifest.GetJobId() != "" {
		return manifest.GetJobId(), true
	}
	if inventory := envelope.GetBuildDiffInventory(); inventory.GetJobId() != "" {
		return inventory.GetJobId(), true
	}
	return "", false
}

// isAttrsPhaseCommand reports whether this command ran the attribute phase.
func isAttrsPhaseCommand(command *store.AgentCommand) bool {
	envelope, ok := decodeCommandEnvelope(command)
	if !ok {
		return false
	}
	return envelope.GetBuildDiffManifest().GetPhase() == agentcontract.DiffManifestPhaseExportAttrs
}

// decodeCommandEnvelope parses the stored command.
//
// The bytes are protojson of the whole Command, so the job id sits behind the oneof
// field name:
//
//	{"build_diff_manifest":{"job_id":"diff_1",...}}
//
// protojson.Unmarshal, NOT encoding/json: the generated message keeps its state in
// unexported fields, so encoding/json leaves it empty WITHOUT returning an error.
// That failure mode is the dangerous one -- every command then looks like it
// belongs to another job, the sweep stops respecting live executions, and healthy
// tasks get re-dispatched until they are marked failed.
func decodeCommandEnvelope(command *store.AgentCommand) (*agentv1.Command, bool) {
	if command == nil || len(command.Payload) == 0 {
		return nil, false
	}
	var envelope agentv1.Command
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(command.Payload, &envelope); err != nil {
		return nil, false
	}
	return &envelope, true
}

// takeoverOutcome is the result of trying to collect one finished command.
//
// Three states, not two, because "the result is not here YET" and "the result will
// never be usable" have opposite consequences:
//
//   - rejected: a skip or an undecodable payload. Look at the next command.
//   - applied: collected and written. Done.
//   - waiting: the command is terminal but its result event has not landed. EVERY
//     result is already lost or still in flight, so re-dispatching now re-runs the
//     phase from scratch -- the Agent deletes its parts and checkpoint on success,
//     so there is nothing to resume from -- and then the next pass collects the
//     original result anyway. For a 2.3h pass that is 2.3h wasted, in precisely the
//     window this sweep exists to cover: the seconds after a Server restart while
//     the result event is still queued.
type takeoverOutcome int

const (
	takeoverRejected takeoverOutcome = iota
	takeoverApplied
	takeoverWaiting
)

// takeOverCompletedInsightCommand applies the result of a command that already
// finished, without re-running anything.
func (s *Server) takeOverCompletedInsightCommand(
	ctx context.Context,
	task *model.DiffManifestTask,
	worker *model.Worker,
	command *store.AgentCommand,
	log *zap.Logger,
) takeoverOutcome {
	reader, ok := s.AgentCommands.(AgentCommandOutcomeReader)
	if !ok {
		// This executor cannot read outcomes (a test double, or an implementation
		// that only dispatches). Re-dispatching is the safe fallback: the Agent
		// resumes from its checkpoint rather than restarting.
		return takeoverRejected
	}
	outcome, err := reader.Outcome(ctx, command.CommandID)
	if err != nil {
		log.Warn("insight resume: read command outcome failed",
			zap.String("command_id", command.CommandID), logging.Err(err))
		return takeoverRejected
	}
	if !outcome.Complete || outcome.AwaitingResultEvent {
		// Terminal status, result event still in flight. Applying it now would
		// write zeros; re-dispatching would throw away the finished work. Wait.
		return takeoverWaiting
	}
	if agentcontract.CommandState(outcome.Status) != agentcontract.CommandCompleted {
		return takeoverRejected
	}
	// A completed command with no payload is not a result. Applying the zero
	// value would mark the task completed with attrs_lines=0 and no artifact --
	// the outcome is unknown, so wait for the event like the listing takeover
	// does (it skips empty payloads explicitly).
	if len(outcome.ResultData) == 0 {
		return takeoverWaiting
	}
	var result agentv1.DiffManifestResult
	{
		if err := json.Unmarshal(outcome.ResultData, &result); err != nil {
			log.Warn("insight resume: decode command result failed",
				zap.String("command_id", command.CommandID), logging.Err(err))
			return takeoverRejected
		}
	}
	// executed=false means "I did not run; someone else holds the lock". It is not
	// a result, and treating it as final strands the task forever.
	if result.Executed != nil && !result.GetExecuted() {
		log.Info("insight resume: command was skipped by the Agent; looking for a usable result",
			zap.String("command_id", command.CommandID))
		return takeoverRejected
	}
	// Re-read the row before writing: the snapshot may be minutes old and this
	// whole-row UPDATE would otherwise push it back in time.
	current, ok := s.Store.GetDiffManifestTask(task.ID)
	if ok && current != nil {
		if current.Status != model.DiffManifestListing && current.Status != model.DiffManifestAttributing {
			// Someone finished or canceled it while this pass was running.
			return takeoverApplied
		}
		task = current
	}
	if !s.claimInsightDispatch(ctx, task, log) {
		return takeoverApplied
	}
	stamp := time.Now().UTC()
	completion := attrsCompletionFor(task, &result, stamp)
	// Targeted, version-fenced write. The version was just bumped by the claim, so
	// expected is the task's current value. If another process moved on between
	// the claim and here, this no-ops instead of overwriting it.
	applied, err := s.Store.CompleteDiffManifestAttrs(ctx, task.ID, task.AttrsDispatchVersion, completion)
	if err != nil {
		log.Warn("insight resume: complete task failed", logging.Err(err))
		return takeoverApplied
	}
	if !applied {
		log.Info("insight resume: task was completed or canceled by another writer")
		return takeoverApplied
	}
	// Re-read so archiveInsightAttrs sees exactly what the store now holds.
	if fresh, ok := s.Store.GetDiffManifestTask(task.ID); ok && fresh != nil {
		task = fresh
	}
	// The normal path archives the artifacts after completing, and a takeover must
	// do the same: otherwise the task shows completed with a download that 404s
	// because nothing was ever uploaded.
	//
	// Detached on purpose. This runs inside the sequential recovery sweep, and the
	// archive can take hours for a multi-GB TSV; doing it inline would stop every
	// other orphaned task from even being examined, and a leader handover would
	// kill the upload midway.
	go s.archiveInsightAttrs(context.Background(), task, worker)
	log.Info("insight resume: took over a completed command",
		zap.String("command_id", command.CommandID),
		zap.Uint64("lines", task.AttrsLines),
		zap.Uint64("bytes", task.AttrsBytes))
	return takeoverApplied
}

// failUnrecoverableInsightTask marks a task failed with a reason that names why.
func (s *Server) failUnrecoverableInsightTask(
	ctx context.Context,
	task *model.DiffManifestTask,
	workerID, why string,
	log *zap.Logger,
) {
	// Claim first: a stale pass must not overwrite a task another process just
	// finished. This path has no other fence.
	if !s.claimInsightDispatch(ctx, task, log) {
		return
	}
	message := fmt.Sprintf(
		"执行 Agent %s 已不可用（%s），任务无法恢复；如需重跑请新建任务", workerID, why)
	if _, err := s.Store.FailDiffManifestAttrs(ctx, task.ID, task.AttrsDispatchVersion, message, time.Now().UTC()); err != nil {
		log.Warn("insight resume: fail task failed", logging.Err(err))
		return
	}
	log.Warn("insight task failed: pinned worker is gone",
		zap.String("worker_id", workerID),
		zap.String("reason", why))
}

// failExhaustedInsightTask marks a task failed after too many re-dispatches.
func (s *Server) failExhaustedInsightTask(ctx context.Context, task *model.DiffManifestTask, log *zap.Logger) {
	message := fmt.Sprintf(
		"任务已重新派发 %d 次仍未完成；请检查后重新运行（断点保留在 Agent 上）",
		task.AttrsResumeAttempts)
	if _, err := s.Store.FailDiffManifestAttrs(ctx, task.ID, task.AttrsDispatchVersion, message, time.Now().UTC()); err != nil {
		log.Warn("insight resume: fail task failed", logging.Err(err))
		return
	}
	log.Warn("insight task failed: attempts exhausted",
		zap.Int("attempts", task.AttrsResumeAttempts))
}

// claimInsightDispatch advances the dispatch version atomically.
//
// Without this, two overlapping sweep passes (or a sweep racing a primary
// handover) could both decide a task has no runner and both dispatch it. The
// version also fences the result: a command issued before the claim carries the
// old version, so its late result is rejected by the caller.
//
// Returns false when someone else claimed first.
func (s *Server) claimInsightDispatch(ctx context.Context, task *model.DiffManifestTask, log *zap.Logger) bool {
	expected := task.AttrsDispatchVersion
	claimed, err := s.Store.ClaimDiffManifestAttrsDispatch(ctx, task.ID, expected, time.Now().UTC())
	if err != nil {
		log.Warn("insight resume: claim dispatch version failed", logging.Err(err))
		return false
	}
	if !claimed {
		log.Info("insight resume: another dispatcher claimed the task first",
			zap.Uint64("expected_version", expected))
		return false
	}
	task.AttrsDispatchVersion = expected + 1
	return true
}

// redispatchInsightTask re-issues the command for the phase the task is stuck in.
func (s *Server) redispatchInsightTask(
	ctx context.Context,
	task *model.DiffManifestTask,
	worker *model.Worker,
	log *zap.Logger,
) {
	if task.AttrsResumeAttempts >= maxInsightResumeAttempts {
		s.failExhaustedInsightTask(ctx, task, log)
		return
	}
	// A listing task created from a pasted selection needs those paths back: they
	// are not in any task column, only in the original command's payload.
	var inline []string
	if (task.Status == model.DiffManifestPending || task.Status == model.DiffManifestListing) &&
		task.SourceRawPath == "" && task.SelectionPath == "" &&
		task.ListType != model.DiffManifestListTypeAll {
		recovered, ok, lookupErr := s.recoverInlineSelection(ctx, task)
		if lookupErr != nil {
			// A store error is transient by nature. Failing the task here would turn
			// a database blip into a permanent "unrecoverable" verdict; the next
			// sweep retries.
			log.Warn("insight resume: read inline selection failed", logging.Err(lookupErr))
			return
		}
		if !ok {
			// Both sources are empty: the command row is gone (older than the
			// lookback) AND the row has no stored selection. That is the window
			// between creating the task and persisting the list, so this really is
			// unrecoverable; saying so beats retrying a task that cannot work.
			message := "任务在列举阶段中断，且原始清单内容已不可恢复；请重新创建任务"
			if _, err := s.Store.FailDiffManifestAttrs(ctx, task.ID, task.AttrsDispatchVersion, message, time.Now().UTC()); err != nil {
				log.Warn("insight resume: fail task failed", logging.Err(err))
			}
			log.Warn("insight task failed: inline selection could not be recovered")
			return
		}
		inline = recovered
		log.Info("insight resume: recovered the pasted selection from the original command",
			zap.Int("paths", len(inline)))
	}

	// Resolve the filesystem for THIS worker before claiming: a worker-local remote
	// resolves to an absolute path that only exists in that Worker's namespace, and
	// a resolution failure must not consume an attempt.
	selection, err := s.schedulableClientForFS(task.SourceFS, task.SourceRegion, worker.ID)
	if err != nil {
		log.Warn("insight resume: resolve worker filesystem failed", logging.Err(err))
		return
	}

	// Register BEFORE claiming. The entry is what stops the next pass from
	// dispatching again, and insight_cancel.go looks it up to cancel. Registering
	// after the claim leaves a window where the version is bumped but nothing owns
	// the task.
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	entry := &manifestImportEntry{cancel: cancel, done: done}
	if _, loaded := s.manifestImports.LoadOrStore(task.ID, entry); loaded {
		cancel()
		log.Info("insight resume: another runner registered first")
		return
	}

	if !s.claimInsightDispatch(ctx, task, log) {
		cancel()
		s.manifestImports.CompareAndDelete(task.ID, entry)
		return
	}
	// Count the attempt only now: everything above can fail without a command ever
	// being issued, and burning the budget on those no-ops fails healthy tasks.
	task.AttrsResumeAttempts++
	if _, err := s.Store.BumpDiffManifestAttrsAttempts(ctx, task.ID, task.AttrsDispatchVersion, task.AttrsResumeAttempts, time.Now().UTC()); err != nil {
		cancel()
		s.manifestImports.CompareAndDelete(task.ID, entry)
		log.Warn("insight resume: record attempt failed", logging.Err(err))
		return
	}
	task.AttrsInterruptedAt = nil

	// The goroutine owns its own copy. runExportManifestTask and the attrs stage
	// mutate the task they are given, and a store that hands out live pointers (the
	// in-memory one does) would then be written from this goroutine with no lock.
	owned := cloneDiffManifestTask(task)
	go func() {
		defer close(done)
		defer cancel()
		defer s.manifestImports.CompareAndDelete(task.ID, entry)
		if owned.Status == model.DiffManifestPending || owned.Status == model.DiffManifestListing {
			s.runExportManifestTask(runCtx, owned, selection, owned.SelectionFS, owned.SelectionPath, inline)
			return
		}
		s.runExportManifestAttrsOnly(runCtx, owned, selection)
	}()
}

// attrsCompletionFor maps an Agent result onto the columns the attrs phase owns.
//
// Shared by the normal path and the takeover path so the two cannot disagree about
// what a result means.
func attrsCompletionFor(task *model.DiffManifestTask, result *agentv1.DiffManifestResult, now time.Time) store.AttrsCompletion {
	completion := store.AttrsCompletion{
		AttrsPath:       result.GetAttrsPath(),
		AttrsLines:      result.GetAttrsLines(),
		AttrsBytes:      result.GetAttrsBytes(),
		HashBytes:       result.GetHashBytes(),
		HashErrors:      result.GetHashErrors(),
		AttrsMissing:    result.GetAttrsMissing(),
		AttrsSkipped:    result.GetAttrsSkipped(),
		OutputPath:      result.GetFilesPath(),
		DifferenceLines: result.GetAttrsLines(),
		SourceLines:     task.SourceLines,
		SourceRawBytes:  task.SourceRawBytes,
		Resumed:         result.GetResumed(),
		ResumedRow:      result.GetResumedFromRow(),
		ResumeReason:    result.GetResumeReason(),
		CompletedAt:     now,
	}
	// source-files.txt and the attrs TSV have one row per existing file.
	// DifferenceLines is what the list page shows as the file count, so it tracks
	// the attrs row count.
	if task.ListType == model.DiffManifestListTypeFiles {
		// file_list skips listing entirely: the attrs phase is the only place that
		// knows how many of the selected files still exist.
		completion.SourceLines = result.GetAttrsLines()
		completion.SourceRawBytes = 0
	}
	return completion
}

// applyAttrsResult copies the Agent's result onto an in-memory task.
//
// Kept for the normal pipeline, which owns its task object and saves whole rows;
// the sweep uses attrsCompletionFor with a fenced update instead.
func (s *Server) applyAttrsResult(task *model.DiffManifestTask, result *agentv1.DiffManifestResult) {
	task.AttrsPath, task.AttrsLines, task.AttrsBytes = result.GetAttrsPath(), result.GetAttrsLines(), result.GetAttrsBytes()
	task.HashBytes, task.HashErrors = result.GetHashBytes(), result.GetHashErrors()
	task.AttrsMissing, task.AttrsSkipped = result.GetAttrsMissing(), result.GetAttrsSkipped()
	task.OutputPath = result.GetFilesPath()
	// source-files.txt and the attrs TSV have one row per existing file.
	// DifferenceLines is what the list page shows as the file count for an export
	// manifest, so it must track the attrs row count.
	task.DifferenceLines = result.GetAttrsLines()
	if task.ListType == model.DiffManifestListTypeFiles {
		// file_list skips listing entirely: the attrs phase is the only place that
		// knows how many of the selected files still exist.
		task.SourceLines = result.GetAttrsLines()
		task.SourceRawBytes = 0
	}
	task.AttrsResumed = result.GetResumed()
	task.AttrsResumedRow = result.GetResumedFromRow()
	task.AttrsResumeReason = result.GetResumeReason()
	// The final row count is authoritative for both live counters. The runner saves
	// this task as a whole row, so leaving them at the last progress sample made a
	// finished task report fewer rows than it wrote -- the sample stops at the last
	// checkpoint, and the rows appended after it are exactly the ones the page needs
	// to stop looking incomplete.
	//
	// It also has to go DOWN sometimes: live progress counts every TSV row (status
	// rows included), while attrs_lines counts the files that survived. A finished
	// task reporting attrs_rows_done > source_lines (16 rows over a 10-line list)
	// makes done/total exceed 100% for any consumer, so completion rewrites the
	// counter instead of taking the maximum.
	//
	// Every surviving path produces exactly one TSV row, so attrs_lines is also the
	// paths row count.
	lines := result.GetAttrsLines()
	task.AttrsRowsDone = lines
	task.AttrsPathsRows = lines
}

// takeOverCompletedInventory applies a finished listing result.
//
// This is a TARGETED write, not a whole-row save: it only touches the source
// columns. Listing also has no Agent-side (job, phase) lock, so a second runner
// starting here would walk the same tree concurrently -- recording the path is what
// lets the next dispatch go straight to attrs.
// Returns the refreshed task on success, or nil when nothing was collected.
func (s *Server) takeOverCompletedInventory(
	ctx context.Context,
	task *model.DiffManifestTask,
	worker *model.Worker,
	commands []store.AgentCommand,
	log *zap.Logger,
) *model.DiffManifestTask {
	reader, ok := s.AgentCommands.(AgentCommandOutcomeReader)
	if !ok {
		return nil
	}
	for i := range commands {
		command := &commands[i]
		if !isInventoryPhaseCommand(command) {
			continue
		}
		if agentcontract.CommandState(command.Status) != agentcontract.CommandCompleted {
			continue
		}
		outcome, err := reader.Outcome(ctx, command.CommandID)
		if err != nil || !outcome.Complete || outcome.AwaitingResultEvent {
			continue
		}
		var inventory agentv1.DiffInventoryResult
		if len(outcome.ResultData) == 0 {
			continue
		}
		if err := protojson.Unmarshal(outcome.ResultData, &inventory); err != nil {
			continue
		}
		if inventory.GetLocalPath() == "" {
			continue
		}
		if !s.claimInsightDispatch(ctx, task, log) {
			return nil
		}
		recorded, err := s.Store.RecordDiffManifestInventory(ctx, task.ID, task.AttrsDispatchVersion,
			inventory.GetLocalPath(), inventory.GetLines(), inventory.GetRawBytes(), time.Now().UTC())
		if err != nil {
			log.Warn("insight resume: record inventory failed", logging.Err(err))
			return nil
		}
		if !recorded {
			return nil
		}
		log.Info("insight resume: collected a finished listing result",
			zap.String("command_id", command.CommandID),
			zap.String("source_raw_path", inventory.GetLocalPath()),
			zap.Uint64("lines", inventory.GetLines()))
		// Return the fresh row rather than mutating the caller's copy: a store that
		// hands out live pointers (the in-memory one does) would otherwise be
		// written outside its own lock.
		if fresh, ok := s.Store.GetDiffManifestTask(task.ID); ok && fresh != nil {
			return fresh
		}
		return nil
	}
	return nil
}

// recoverInlineSelection reads a pasted selection back so it can be re-dispatched.
//
// A file_list/dir_list export created from pasted paths carries them in the
// materialize command's payload (protojson in agent_commands), and the create path
// ALSO persists the same raw list in diff_manifest_tasks.selection_paths.
//
// The command is the first choice because it is self-contained, but its lookup is
// bounded by insightCommandLookback (24h). A Worker that has been offline longer
// than that -- exactly the case the resume sweep exists for -- has no command row
// left, so without the stored copy the task would be failed as unrecoverable while
// its selection sat in the database.
func (s *Server) recoverInlineSelection(ctx context.Context, task *model.DiffManifestTask) ([]string, bool, error) {
	var lookupErr error
	commands, err := s.Store.ListAgentCommandsForWorker(ctx, store.ListAgentCommandsForWorkerParams{
		WorkerID: task.SourceWorkerID,
		JobID:    task.ID,
		Since:    time.Now().UTC().Add(-insightCommandLookback),
	})
	if err != nil {
		// Remember it but keep going: the stored copy below is what actually
		// survives the lookback, so a command-table error must not decide the task's
		// fate on its own.
		lookupErr = err
		commands = nil
	}
	for i := range commands {
		envelope, ok := decodeCommandEnvelope(&commands[i])
		if !ok {
			continue
		}
		inventory := envelope.GetBuildDiffInventory()
		if inventory.GetJobId() != task.ID {
			continue
		}
		if inventory.GetPhase() != agentcontract.DiffInventoryPhaseMaterialize {
			continue
		}
		if selection := inventory.GetSelectionPaths(); len(selection) > 0 {
			return selection, true, nil
		}
	}
	// The stored copy is the same raw pasted list the command carried (the create
	// path writes req.SelectionPaths verbatim), so it can be used as-is: no
	// materialize step, that happens on the Agent once it receives the command.
	if task.SelectionPathCount > 0 {
		selection, selErr := s.Store.GetDiffManifestSelectionPaths(ctx, task.ID)
		if selErr == nil && len(selection) > 0 {
			return selection, true, nil
		}
		if selErr != nil && lookupErr == nil {
			lookupErr = selErr
		}
	}
	return nil, false, lookupErr
}

// isInventoryPhaseCommand reports whether this command is a listing (inventory) one.
func isInventoryPhaseCommand(command *store.AgentCommand) bool {
	envelope, ok := decodeCommandEnvelope(command)
	if !ok {
		return false
	}
	return envelope.GetBuildDiffInventory().GetJobId() != ""
}

// cloneDiffManifestTask copies a task for a goroutine to own.
func cloneDiffManifestTask(task *model.DiffManifestTask) *model.DiffManifestTask {
	if task == nil {
		return nil
	}
	clone := *task
	// The slice is shared by every writer of this task; copy it so a later append
	// cannot be observed by the one the caller still holds.
	clone.ExportAttrs = append([]string(nil), task.ExportAttrs...)
	return &clone
}

// HandleAttrsProgress records one progress sample from an export attribute pass.
//
// Best effort end to end: the Agent sends it on the transient channel, the Server
// may never see it, and losing one costs at most one refresh interval of accuracy
// because the counters are absolute.
func (s *Server) HandleAttrsProgress(msg *agentv1.AttrsProgress) {
	if msg == nil || msg.GetJobId() == "" {
		return
	}
	// Only the single-sided export reports today. A diff run's two sides share the
	// job id, so applying either sample would make the bar jump between two
	// different denominators; wait until the diff pipeline can say which side it is
	// showing.
	if prefix := msg.GetOutPrefix(); prefix != "" && prefix != agentcontract.OutPrefixSource {
		return
	}
	// Bounded on purpose: this runs inline on the Agent's event RPC, so a slow or
	// locked database would hold up that Worker's heartbeat instead of dropping
	// one progress sample. Losing a sample costs a stale bar for a few seconds.
	ctx, cancel := context.WithTimeout(context.Background(), attrsProgressWriteTimeout)
	defer cancel()
	if err := s.Store.SetDiffManifestAttrsProgress(ctx, msg.GetJobId(),
		msg.GetRowsDone(), msg.GetPathsRows(), msg.GetHashBytes(), time.Now().UTC()); err != nil {
		s.log().Warn("attrs progress: persist failed",
			zap.String("job_id", msg.GetJobId()), logging.Err(err))
	}
}

// attrsProgressWriteTimeout bounds the progress write. Generous enough for a
// loaded primary, short enough that a stuck one cannot stall the event stream.
const attrsProgressWriteTimeout = 2 * time.Second

// noteInsightTakeoverWait counts consecutive sweeps that saw a completed command
// whose result event had still not arrived, and returns the new count.
func (s *Server) noteInsightTakeoverWait(taskID string) int {
	counter, _ := s.insightTakeoverWaits.LoadOrStore(taskID, &atomic.Int32{})
	return int(counter.(*atomic.Int32).Add(1))
}

// clearInsightTakeoverWait forgets the counter once a result has been applied.
func (s *Server) clearInsightTakeoverWait(taskID string) {
	s.insightTakeoverWaits.Delete(taskID)
}
