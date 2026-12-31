package api

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/rclonemodel"
	"github.com/microyahoo/dataflux/internal/store"
)

type AgentCommandExecutor interface {
	Execute(context.Context, string, string, string, *agentv1.Command) (store.AgentCommandOutcome, error)
}

// AgentCommandOutcomeReader is the optional half of the executor the insight
// resume sweep needs: reading a command outcome WITHOUT dispatching, so it can
// collect a result whose waiting goroutine died with the previous Server
// process.
//
// It is a separate interface rather than a method on AgentCommandExecutor so a
// test double that only ever dispatches does not have to answer a question it
// has no state for. The sweep type-asserts and simply re-dispatches when the
// executor cannot read outcomes.
type AgentCommandOutcomeReader interface {
	Outcome(context.Context, string) (store.AgentCommandOutcome, error)
}

type manifestWorker interface {
	SplitManifest(context.Context, *agentv1.SplitManifest) (*agentv1.ManifestSplitResult, error)
}

type workerOperations interface {
	ListTopLevel(context.Context, string, string) (rclonemodel.TopLevelListing, error)
	Stat(context.Context, string, string) (*rclonemodel.ListItem, error)
	// StatLocal answers existence with a POSIX stat on the Worker's own
	// filesystem namespace. Only Workers advertising the stat_local capability
	// implement it; callers must gate on workerHasCapability first.
	//
	// Deprecated: GET /api/fs/stat probes now go through AgentStatQueries
	// (stat_query) on both routes. This durable stat_path method has no
	// production caller and remains only for old callers and test seams; remove
	// it once the rollback compatibility window for pre-stat_query Servers ends.
	StatLocal(context.Context, string) (*agentv1.StatPathResult, error)
	ReadFile(context.Context, string, string, int64) ([]byte, int64, bool, error)
	QueryLocalMounts(context.Context, []string) (*agentv1.LocalMountsResult, error)
}

// manifestGCWorker is the manifest directory reconciliation surface. It is
// separate from workerOperations so test doubles for listing/stat do not have
// to implement it.
type manifestGCWorker interface {
	ScanManifestDirs(ctx context.Context, root, after string, limit uint32) (*agentv1.ScanManifestDirsResult, error)
	DeleteManifestDir(ctx context.Context, root, taskID, version string) (*agentv1.DeleteManifestDirResult, error)
	ScanInsightTaskDirs(ctx context.Context, root, after string, limit uint32) (*agentv1.ScanInsightTaskDirsResult, error)
	DeleteInsightTaskDir(ctx context.Context, root, jobID string) (*agentv1.DeleteInsightTaskDirResult, error)
}

type agentWorker struct {
	executor            AgentCommandExecutor
	workerID            string
	remoteConfigVersion string
}

func (s *Server) clientForWorker(worker *model.Worker) workerOperations {
	if s.AgentCommands != nil {
		return &agentWorker{executor: s.AgentCommands, workerID: worker.ID, remoteConfigVersion: worker.EffectiveConfigVersion}
	}
	if s.workerOperationsFactory != nil {
		return s.workerOperationsFactory(worker)
	}
	return unavailableWorkerOperations{}
}

type unavailableWorkerOperations struct{}

func (unavailableWorkerOperations) unavailable() error {
	return fmt.Errorf("Agent command gateway is not configured")
}

func (u unavailableWorkerOperations) ListTopLevel(context.Context, string, string) (rclonemodel.TopLevelListing, error) {
	return rclonemodel.TopLevelListing{}, u.unavailable()
}
func (u unavailableWorkerOperations) Stat(context.Context, string, string) (*rclonemodel.ListItem, error) {
	return nil, u.unavailable()
}

// Deprecated: see workerOperations.StatLocal.
func (u unavailableWorkerOperations) StatLocal(context.Context, string) (*agentv1.StatPathResult, error) {
	return nil, u.unavailable()
}
func (u unavailableWorkerOperations) ReadFile(context.Context, string, string, int64) ([]byte, int64, bool, error) {
	return nil, 0, false, u.unavailable()
}
func (u unavailableWorkerOperations) QueryLocalMounts(context.Context, []string) (*agentv1.LocalMountsResult, error) {
	return nil, u.unavailable()
}

func (c *agentWorker) execute(ctx context.Context, commandType string, command *agentv1.Command, target any) error {
	outcome, err := c.executor.Execute(ctx, c.workerID, "worker", commandType, command)
	if err != nil {
		return err
	}
	if target == nil || len(outcome.ResultData) == 0 {
		return nil
	}
	if err := json.Unmarshal(outcome.ResultData, target); err != nil {
		return fmt.Errorf("decode Agent %s result: %w", commandType, err)
	}
	return nil
}

func (c *agentWorker) ListTopLevel(ctx context.Context, fs, remote string) (rclonemodel.TopLevelListing, error) {
	return c.listTopLevel(ctx, fs, remote, 0)
}

// scanTopLevelLister is implemented by workers that can bound the wait for a
// scan listing's first line. Test doubles that only implement ListTopLevel
// fall back to the unbounded listing.
type scanTopLevelLister interface {
	ListTopLevelForScan(ctx context.Context, fs, remote string, firstEntryTimeout time.Duration) (rclonemodel.TopLevelListing, error)
}

// ListTopLevelForScan asks the Agent to stop the listing when no line has
// arrived within firstEntryTimeout. rclone prints nothing for a directory
// until it has read all of it, so a silent root is too large to shard by its
// top-level entries; the Agent reports it truncated and the scan builds a
// recursive manifest instead.
func (c *agentWorker) ListTopLevelForScan(ctx context.Context, fs, remote string, firstEntryTimeout time.Duration) (rclonemodel.TopLevelListing, error) {
	return c.listTopLevel(ctx, fs, remote, firstEntryTimeout)
}

func (c *agentWorker) listTopLevel(ctx context.Context, fs, remote string, firstEntryTimeout time.Duration) (rclonemodel.TopLevelListing, error) {
	var result struct {
		Directories        []string `json:"directories"`
		Files              []string `json:"files"`
		Truncated          bool     `json:"truncated"`
		FirstEntryTimedOut bool     `json:"first_entry_timed_out"`
	}
	action := &agentv1.StartListTopLevel{Fs: fs, Remote: remote, RemoteConfigVersion: c.remoteConfigVersion}
	if firstEntryTimeout > 0 {
		action.FirstEntryTimeoutMs = uint32(firstEntryTimeout / time.Millisecond)
	}
	err := c.execute(ctx, "list_top_level", &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_StartListTopLevel{StartListTopLevel: action},
	}, &result)
	return rclonemodel.TopLevelListing{
		Directories: result.Directories, Files: result.Files,
		Truncated: result.Truncated, FirstEntryTimedOut: result.FirstEntryTimedOut,
	}, err
}

// Stat reports whether fs+remote exists and, if so, whether it is a file or a
// directory, via rclone's "operations/stat" RC call. item is nil when the path
// does not exist.
func (c *agentWorker) Stat(ctx context.Context, fs, remote string) (*rclonemodel.ListItem, error) {
	var result struct {
		Item *rclonemodel.ListItem `json:"item"`
	}
	err := c.execute(ctx, "stat", &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_Stat{Stat: &agentv1.Stat{Fs: fs, Remote: remote, RemoteConfigVersion: c.remoteConfigVersion}},
	}, &result)
	return result.Item, err
}

// StatLocal asks the Agent to stat a worker-local absolute path through the
// durable stat_path command. Unlike Stat it does not go through rclone, so a
// missing path costs one lstat instead of a parent-directory enumeration.
//
// Deprecated: every GET /api/fs/stat probe now uses the transient stat_query
// path (AgentStatQuerier), so nothing in production calls this method. Keep it
// only for rollback compatibility with Servers that predate stat_query.
func (c *agentWorker) StatLocal(ctx context.Context, path string) (*agentv1.StatPathResult, error) {
	var result agentv1.StatPathResult
	err := c.execute(ctx, "stat_path", &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_StatPath{StatPath: &agentv1.StatPath{Path: path}},
	}, &result)
	return &result, err
}

func (c *agentWorker) QueryLocalMounts(ctx context.Context, candidatePaths []string) (*agentv1.LocalMountsResult, error) {
	var result agentv1.LocalMountsResult
	err := c.execute(ctx, "query_local_mounts", &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_QueryLocalMounts{QueryLocalMounts: &agentv1.QueryLocalMounts{CandidatePaths: candidatePaths}},
	}, &result)
	return &result, err
}

// ReadFile fetches one durable chunk of a remote file through the Agent.
func (c *agentWorker) ReadFile(ctx context.Context, fs, filePath string, offset int64) ([]byte, int64, bool, error) {
	var result struct {
		Data       []byte `json:"data"`
		NextOffset int64  `json:"next_offset"`
		EOF        bool   `json:"eof"`
	}
	err := c.execute(ctx, "read_file", &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_ReadFile{ReadFile: &agentv1.ReadFile{Fs: fs, Path: filePath, Offset: offset, RemoteConfigVersion: c.remoteConfigVersion}},
	}, &result)
	return result.Data, result.NextOffset, result.EOF, err
}

func (c *agentWorker) SplitManifest(ctx context.Context, request *agentv1.SplitManifest) (*agentv1.ManifestSplitResult, error) {
	var result agentv1.ManifestSplitResult
	command := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_SplitManifest{SplitManifest: request},
	}
	err := c.execute(ctx, "split_manifest", command, &result)
	return &result, err
}

func (c *agentWorker) ScanManifestDirs(ctx context.Context, root, after string, limit uint32) (*agentv1.ScanManifestDirsResult, error) {
	var result agentv1.ScanManifestDirsResult
	command := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_ScanManifestDirs{ScanManifestDirs: &agentv1.ScanManifestDirs{Root: root, After: after, Limit: limit}},
	}
	err := c.execute(ctx, "scan_manifest_dirs", command, &result)
	return &result, err
}

func (c *agentWorker) DeleteManifestDir(ctx context.Context, root, taskID, version string) (*agentv1.DeleteManifestDirResult, error) {
	var result agentv1.DeleteManifestDirResult
	command := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_DeleteManifestDir{DeleteManifestDir: &agentv1.DeleteManifestDir{Root: root, TaskId: taskID, Version: version}},
	}
	err := c.execute(ctx, "delete_manifest_dir", command, &result)
	return &result, err
}

func (c *agentWorker) ScanInsightTaskDirs(ctx context.Context, root, after string, limit uint32) (*agentv1.ScanInsightTaskDirsResult, error) {
	var result agentv1.ScanInsightTaskDirsResult
	command := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_ScanInsightTaskDirs{ScanInsightTaskDirs: &agentv1.ScanInsightTaskDirs{Root: root, After: after, Limit: limit}},
	}
	err := c.execute(ctx, "scan_insight_task_dirs", command, &result)
	return &result, err
}

func (c *agentWorker) DeleteInsightTaskDir(ctx context.Context, root, jobID string) (*agentv1.DeleteInsightTaskDirResult, error) {
	var result agentv1.DeleteInsightTaskDirResult
	command := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_WORKER,
		Action: &agentv1.Command_DeleteInsightTaskDir{DeleteInsightTaskDir: &agentv1.DeleteInsightTaskDir{Root: root, JobId: jobID}},
	}
	err := c.execute(ctx, "delete_insight_task_dir", command, &result)
	return &result, err
}
