package agent

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/agentstate"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/logging"
)

var errCopyRecheck = errors.New("copyfile result is unverified; background reconciliation pending")

type copyCommandKey struct{}

type copyFileRC interface {
	StartCopyFile(context.Context, string, string, string, string, string, func() error) (int64, error)
	StopGroup(context.Context, string) error
}

func copyStepGroup(parts ...string) string {
	data, _ := json.Marshal(parts)
	return fmt.Sprintf("copyfile-%x", sha256.Sum256(data))
}

// copyFile resumes exactly the step named by the command and both endpoints.
// Agent shutdown leaves its transfer and local checkpoint for the next process.
func (e *Executor) copyFile(ctx context.Context, src, srcPath, dst, dstPath string) error {
	if !e.cfg.IndependentRCD {
		return e.rclone.CopyFile(ctx, src, srcPath, dst, dstPath)
	}
	id, _ := ctx.Value(copyCommandKey{}).(string)
	if id == "" {
		return errors.New("copyfile requires an owning command")
	}
	rc, ok := e.rclone.(copyFileRC)
	if !ok {
		return errors.New("independent rcd does not support asynchronous copyfile")
	}
	group := copyStepGroup(id, src, srcPath, dst, dstPath)
	if err := ctx.Err(); err != nil {
		return err
	}
	step, _, err := e.store.ClaimCopyStep(ctx, id, group, e.cfg.RcloneInstanceID)
	if err != nil {
		return err
	}
	if step.Finished {
		if step.Failure != "" {
			return errors.New(step.Failure)
		}
		return nil
	}
	if step.Unsubmitted && !step.Parked {
		if err := e.submitCopyStep(ctx, rc, &step, src, srcPath, dst, dstPath); err != nil {
			return err
		}
	}
	return e.waitCopyStep(ctx, step)
}

func (e *Executor) submitCopyStep(ctx context.Context, rc copyFileRC, step *agentstate.CopyStep, src, srcPath, dst, dstPath string) error {
	group := step.Group
	if _, started := e.copySubmissions.LoadOrStore(group, struct{}{}); started {
		return errCopyRecheck
	}
	defer e.copySubmissions.Delete(group)
	operation, _ := ctx.Value(copyOperationKey{}).(string)
	var claimErr error
	var err error
	step.JobID, err = rc.StartCopyFile(ctx, src, srcPath, dst, dstPath, group, func() error {
		claimed, err := e.store.BeginCopyStepSubmission(ctx, group, e.cfg.RcloneInstanceID, operation)
		if err != nil {
			claimErr = err
			return err
		}
		if !claimed {
			claimErr = agentstate.ErrStopRequested
			return claimErr
		}
		step.Unsubmitted = false
		step.GenerationBound = true
		step.Generation = e.cfg.RcloneInstanceID
		return nil
	})
	if claimErr != nil {
		return claimErr
	}
	if rcloneclient.StartNotSubmitted(err) {
		step.Finished, step.Failure = true, err.Error()
		_, saveErr := e.finishCopyStep(*step)
		return errors.Join(err, saveErr)
	}
	var accepted *rcloneclient.AcceptedInNewGeneration
	if errors.As(err, &accepted) {
		step.Generation, step.JobID = accepted.ExecuteID, accepted.JobID
		err = nil
	}
	if err == nil {
		err = e.store.CheckpointCopyStep(e.ctx, *step)
	}
	if err != nil {
		e.log().Warn("copyfile submission needs reconciliation", zap.String("group", group), logging.Err(err))
	}
	return nil
}

func (e *Executor) parkManifestCopies(operationID string) (bool, error) {
	commands, err := e.store.UnfinishedCopyCommands(e.ctx)
	if err != nil {
		return false, err
	}
	pending := false
	for _, receipt := range commands {
		var command agentv1.Command
		if err := proto.Unmarshal(receipt.Payload, &command); err != nil {
			return false, fmt.Errorf("decode copy producer %s: %w", receipt.CommandID, err)
		}
		var producerID string
		switch {
		case command.GetBuildDiffInventory() != nil:
			producerID = command.GetBuildDiffInventory().GetJobId()
		case command.GetBuildDiffManifest() != nil:
			producerID = command.GetBuildDiffManifest().GetJobId()
		case command.GetBuildListManifest() != nil:
			action := command.GetBuildListManifest()
			producerID = agentcontract.ManifestOperationID(action.GetTaskId(), action.GetManifestVersion())
		case command.GetSplitManifest() != nil:
			action := command.GetSplitManifest()
			producerID = agentcontract.ManifestOperationID(action.GetTaskId(), action.GetManifestVersion())
		}
		if strings.TrimSpace(producerID) == operationID {
			if err := e.store.ParkCommandCopies(e.ctx, receipt.CommandID); err != nil {
				return false, err
			}
			pending = true
		}
	}
	return pending, nil
}

// Before a command is reported expired, account for writes its previous
// process may already have started. A business cancellation can stop the
// original group, while process shutdown leaves the record for its successor.
func (e *Executor) finishOutstandingCopies(commandID string) error {
	ctx, cancel := context.WithCancel(e.ctx)
	cancel()
	for {
		step, err := e.store.UnfinishedCopyStep(e.ctx, commandID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if _, err := e.waitCopyStepResult(ctx, step); err != nil {
			return err
		}
	}
}

func (e *Executor) waitCopyStep(ctx context.Context, step agentstate.CopyStep) error {
	result, err := e.waitCopyStepResult(ctx, step)
	if err != nil {
		return err
	}
	if result.Failure != "" {
		return errors.New(result.Failure)
	}
	return ctx.Err()
}

func (e *Executor) finishCopyStep(step agentstate.CopyStep) (agentstate.CopyStep, error) {
	for e.ctx.Err() == nil {
		if err := e.store.CheckpointCopyStep(e.ctx, step); err == nil {
			return step, nil
		} else {
			e.log().Warn("checkpoint terminal copyfile", zap.String("group", step.Group), logging.Err(err))
		}
		select {
		case <-e.ctx.Done():
		case <-time.After(time.Second):
		}
	}
	return step, e.ctx.Err()
}

func (e *Executor) waitCopyStepResult(ctx context.Context, step agentstate.CopyStep) (agentstate.CopyStep, error) {
	deferred := fmt.Errorf("%w: group %s", errCopyRecheck, step.Group)
	if step.Parked {
		return step, deferred
	}
	delay := 500 * time.Millisecond
	for e.ctx.Err() == nil {
		status, err := e.observeCopyStep(&step)
		if err == nil && status.Finished {
			step.Finished = true
			if !status.Success {
				step.Failure = fmt.Sprintf("copyfile failed: %s", status.Error)
			}
			return e.finishCopyStep(step)
		}
		// A full scan can miss a delayed registration. Park the step so
		// the command can surface the uncertainty while we keep checking.
		if (ctx.Err() != nil || errors.Is(err, rcloneclient.ErrJobGroupNotFound)) && e.ctx.Err() == nil {
			if err := e.store.ParkCopyStep(e.ctx, step.Group); err != nil {
				return step, err
			}
			return step, deferred
		}
		if errors.Is(err, rcloneclient.ErrDiscoveryPending) {
			delay = time.Second
		} else if err != nil {
			delay = min(2*delay, 30*time.Second)
		} else {
			delay = 500 * time.Millisecond
		}
		select {
		case <-e.ctx.Done():
			return step, e.ctx.Err()
		case <-ctx.Done():
		case <-time.After(delay):
		}
	}
	return step, e.ctx.Err()
}

// Discovery and CopyFile reconciliation each process one item per tick on
// separate loops, so a CopyFile stop cannot block discovery of shard jobs.
func (e *Executor) reconcilePeriodically(reconcile func()) {
	ticker := time.NewTicker(min(time.Second, e.cfg.PollInterval))
	defer ticker.Stop()
	for e.ctx.Err() == nil {
		reconcile()
		select {
		case <-e.ctx.Done():
		case <-ticker.C:
		}
	}
}

const copyMissingGrace = time.Minute

func (e *Executor) recheckCopy(rc copyFileRC, now time.Time) error {
	step, err := e.store.NextCopyRecheck(e.ctx, now)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	delay := time.Second
	if !step.Finished {
		status, err := e.observeCopyStep(&step)
		// Only complete same-generation scans count. Parking prevents a new
		// submission, and the Agent lock excludes senders from a previous boot.
		_, sending := e.copySubmissions.Load(step.Group)
		missing := !sending && step.JobID == 0 && step.GenerationBound && step.Generation == e.cfg.RcloneInstanceID && errors.Is(err, rcloneclient.ErrJobGroupNotFound)
		if missing {
			if first, ok := e.copyMissingSince[step.Group]; !ok {
				if e.copyMissingSince == nil {
					e.copyMissingSince = make(map[string]time.Time)
				}
				e.copyMissingSince[step.Group] = now
			} else if now.Sub(first) >= copyMissingGrace {
				status = &rcloneclient.JobStatus{Finished: true, Error: "copyfile group remained absent after submission ended"}
				err = nil
			}
		} else if !errors.Is(err, rcloneclient.ErrDiscoveryPending) {
			delete(e.copyMissingSince, step.Group)
		}
		switch {
		case err == nil && status.Finished:
			step.Finished = true
			step.Failure = "copyfile command expired or was canceled before the result was consumed"
			if !status.Success {
				step.Failure = fmt.Sprintf("copyfile failed: %s", status.Error)
			}
			if err := e.store.CheckpointCopyStep(e.ctx, step); err != nil {
				return err
			}
		case err == nil:
			if err := rc.StopGroup(e.ctx, step.Group); err != nil {
				e.log().Warn("stop deferred copyfile", zap.String("group", step.Group), logging.Err(err))
			}
		case !errors.Is(err, rcloneclient.ErrDiscoveryPending):
			delay = 30 * time.Second
			e.log().Warn("verify deferred copyfile", zap.String("group", step.Group), logging.Err(err))
		}
	}
	if step.Finished {
		delete(e.copyMissingSince, step.Group)
	}
	return e.store.ScheduleCopyRecheck(e.ctx, step, now.Add(delay))
}

func (e *Executor) completeDeferredUnsubmitted() error {
	pending, err := e.store.NextDeferredUnsubmitted(e.ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	cmd, detail := new(agentv1.Command), new(agentv1.ErrorDetail)
	if err := proto.Unmarshal(pending.Command, cmd); err != nil {
		return err
	}
	if err := proto.Unmarshal(pending.Detail, detail); err != nil {
		return err
	}
	if err := e.persistUnsubmitted(pending.CommandID, cmd, pending.From, pending.Stage, detail); err != nil && !errors.Is(err, agentstate.ErrInvalidTransition) {
		return err
	}
	return e.store.ClearDeferredUnsubmitted(e.ctx, pending.CommandID)
}

func (e *Executor) observeCopyStep(step *agentstate.CopyStep) (*rcloneclient.JobStatus, error) {
	if step.Unsubmitted {
		const reason = "copyfile was never submitted to rcd"
		finished, err := e.store.FinishUnsubmittedCopyStep(e.ctx, step.Group, reason)
		if err != nil {
			return nil, err
		}
		if finished {
			return &rcloneclient.JobStatus{Finished: true, Error: reason}, nil
		}
		// Another caller crossed the send boundary before the update.
		step.Unsubmitted = false
	}
	lister, canList := e.rclone.(interface {
		ListJobs(context.Context) (*rcloneclient.JobList, error)
	})
	if (step.JobID != 0 || step.GenerationBound) && step.Generation != e.cfg.RcloneInstanceID {
		// An accepted start can also belong to a newer daemon than this
		// Agent. Verify the live generation before declaring the job lost.
		if canList {
			list, err := lister.ListJobs(e.ctx)
			if err != nil {
				return nil, err
			}
			if list.ExecuteID == e.cfg.RcloneInstanceID {
				return &rcloneclient.JobStatus{Finished: true, Error: fmt.Sprintf("rcd %s replaced before copyfile result for group %s was recorded; verify destination", step.Generation, step.Group)}, nil
			}
		}
		return nil, errors.New("copyfile belongs to a different rcd generation")
	}
	if step.JobID == 0 {
		match, err := e.rclone.UniqueJobByGroup(e.ctx, step.Group)
		if err != nil {
			// Older intents may have reached the replacement. An absence in
			// a job-list snapshot does not exclude delayed registration.
			return nil, err
		}
		if match.Group != step.Group || match.ExecuteID != e.cfg.RcloneInstanceID || match.ID <= 0 {
			return nil, errors.New("discovered copyfile identity mismatch")
		}
		step.Generation, step.JobID = match.ExecuteID, match.ID
		if err := e.store.CheckpointCopyStep(e.ctx, *step); err != nil {
			return nil, err
		}
	}
	job, err := e.rclone.JobStatus(e.ctx, step.JobID)
	if errors.Is(err, rcloneclient.ErrJobNotFound) {
		// A missing job/status reply has no executeId. Confirm both the
		// generation and absence before publishing a lost result.
		if e.confirmMissingRcloneJob(e.ctx, step.Generation, step.JobID) {
			return &rcloneclient.JobStatus{Finished: true, Error: err.Error()}, nil
		}
	}
	if err != nil {
		return nil, err
	}
	if job.Group != step.Group || job.ExecuteID != step.Generation || job.ID != step.JobID {
		return nil, errors.New("copyfile status identity mismatch")
	}
	return job, nil
}
