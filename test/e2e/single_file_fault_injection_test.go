package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
	"github.com/microyahoo/dataflux/test/framework/testenv"
)

// These cases reproduce the production race behind "scan plans a dir_list
// root-file shard for a single-file source, and every copy attempt fails with
// 'is a file not a directory'": the Agent's operations/fsinfo probe of the
// source path fails transiently, so rclone's ErrorIsFile signal is lost, while
// the following lsf succeeds and prints the file's own name. A real local
// mount never flakes, so the suite installs a shim as the Agent's rclone that
// fails selected RC calls deterministically (test/e2e/faultinject/rclone_flaky)
// while passing everything else through.
//
// This is the only detection path for importer/dmctl/API tasks, and the
// ambiguity confirmation is what keeps a failed probe from planning a shard
// that can never copy.

const (
	envFailFsInfo   = "DATAFLUX_E2E_RCLONE_FAIL_FSINFO"
	envFailStat     = "DATAFLUX_E2E_RCLONE_FAIL_STAT"
	envFailContains = "DATAFLUX_E2E_RCLONE_FAIL_CONTAINS"
)

var flakyShimBuild struct {
	once sync.Once
	path string
	err  error
}

func (s *E2ETestSuite) repoRoot() string {
	dir, err := os.Getwd()
	s.Require().NoError(err, "get working directory")
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		s.Require().NotEqual(parent, dir, "go.mod not found above %s", dir)
		dir = parent
	}
}

// flakyRcloneShim builds (once per suite) the rclone shim the Agent will
// supervise. The real rclone path is the same binary the suite downloaded for
// its other agents.
func (s *E2ETestSuite) flakyRcloneShim() string {
	flakyShimBuild.once.Do(func() {
		out := filepath.Join(s.env.WorkDir(), "rclone-flaky")
		cmd := exec.Command("go", "build", "-o", out, "./test/e2e/faultinject/rclone_flaky")
		cmd.Dir = s.repoRoot()
		if b, err := cmd.CombinedOutput(); err != nil {
			flakyShimBuild.err = fmt.Errorf("build rclone shim: %w: %s", err, b)
			return
		}
		flakyShimBuild.path = out
	})
	s.Require().NoError(flakyShimBuild.err)
	return flakyShimBuild.path
}

type flakyWorker struct {
	id     string
	handle testenv.AgentHandle
}

func (s *E2ETestSuite) agentLogs(handle testenv.AgentHandle) string {
	logs, err := handle.GetLogs()
	s.Require().NoError(err, "read agent logs")
	return string(logs)
}

// startFlakyWorker starts a dedicated region-a worker whose rclone is the
// injection shim. Tasks in these cases pin themselves to it, so the shortened
// fault window cannot affect other cases.
func (s *E2ETestSuite) startFlakyWorker(name string, injection map[string]string) *flakyWorker {
	ctx := context.Background()
	realRclone := filepath.Join(s.env.WorkDir(), "rclone")
	_, err := os.Stat(realRclone)
	s.Require().NoError(err, "suite rclone binary should already exist")

	env := map[string]string{"DATAFLUX_E2E_RCLONE_REAL": realRclone}
	for k, v := range injection {
		env[k] = v
	}
	workerID := "e2e-worker-flaky-" + name
	handle, err := s.env.StartAgent(ctx, &testenv.AgentConfig{
		WorkerID:     workerID,
		Region:       regionACode,
		RcloneBinary: s.flakyRcloneShim(),
		ExtraEnv:     env,
	})
	s.Require().NoError(err, "start flaky rclone worker %s", workerID)
	s.agentHandles = append(s.agentHandles, handle)
	s.Require().NoError(s.serverClient.WaitForWorkerOnline(ctx, workerID, 30*time.Second))
	s.Require().NoError(s.serverClient.WaitForWorkerSchedulable(ctx, workerID, 60*time.Second))
	s.Require().NoError(s.serverClient.WaitForWorkerHealthy(ctx, workerID, 60*time.Second))
	s.T().Logf("flaky worker %s ready", workerID)
	return &flakyWorker{id: workerID, handle: handle}
}

func (s *E2ETestSuite) assertSingleFilePlan(taskID, sourceFS string) {
	shards := s.listShardsDB(taskID)
	s.Require().Len(shards, 1, "single-file source must yield exactly one shard")
	s.Assert().Equal("files[0-0]", shards[0].PathPrefix,
		"planned shard must be a file_list batch, not a dir_list root-file shard")
	s.Assert().Equal([]string{sourceFS}, shards[0].Paths,
		"the shard must hold the exact source path, not a name relative to a file root")
}

// TestSingleFileFsInfoFailureFallsBackToConfirm is the production task shape:
// an importer-style task whose fsinfo probe fails once.
// The scan must confirm the ambiguous one-entry listing with operations/stat
// and plan a file_list shard instead of a dir_list root-file shard.
func (s *E2ETestSuite) TestSingleFileFsInfoFailureFallsBackToConfirm() {
	ctx := context.Background()

	srcFile := filepath.Join(s.mountA1, "inject-fsinfo-src.jsonl")
	dstDir := filepath.Join(s.mountA2, "inject-fsinfo-dst")
	s.Require().NoError(os.WriteFile(srcFile, []byte("injected probe\n"), 0o644))

	worker := s.startFlakyWorker("fsinfo", map[string]string{
		envFailFsInfo:   "1",
		envFailContains: filepath.Base(srcFile),
	})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-inject-fsinfo",
		SourceFS:      remoteA + ":" + srcFile,
		DestinationFS: remoteA + ":" + dstDir,
		PinnedWorkers: []string{worker.id},
		// 导入方形态：不传筛选，filter_type 落 all。
	})
	s.Require().NoError(err, "create importer-style single-file task")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.Assert().Equal(model.FilterFileList, final.FilterType,
		"a confirmed single-file source must be rewritten to file_list")
	s.assertShardsConsistent(task.ID)
	s.assertSingleFilePlan(task.ID, remoteA+":"+srcFile)
	s.assertCopied(task.ID, dstDir, map[string]string{filepath.Base(srcFile): "injected probe\n"})

	agentLogs := s.agentLogs(worker.handle)
	s.Assert().Contains(agentLogs, "injected /operations/fsinfo failure",
		"the fault shim must actually have failed the scan probe")

	s.Assert().True(s.serverLogHasMessage(task.ID, "scan: listing confirmed source is a single file, copying as file_list"),
		"the scan must confirm the ambiguous listing itself")
	s.Assert().False(s.serverLogHasMessage(task.ID, "scan: dir_list auto-derived top-level entries"),
		"the ambiguous listing must not be planned as a directory")
}

// TestSingleFileConfirmFailureFailsScan covers the case where both probes fail:
// fsinfo loses the signal and operations/stat cannot establish the type either.
// The scan must fail the task before planning any shard — the old behavior
// created a broken dir_list shard and burned rclone retries on it.
func (s *E2ETestSuite) TestSingleFileConfirmFailureFailsScan() {
	ctx := context.Background()

	srcFile := filepath.Join(s.mountA1, "inject-confirm-src.jsonl")
	dstDir := filepath.Join(s.mountA2, "inject-confirm-dst")
	s.Require().NoError(os.WriteFile(srcFile, []byte("confirm probe\n"), 0o644))

	worker := s.startFlakyWorker("confirm-fail", map[string]string{
		envFailFsInfo:   "1",
		envFailStat:     "1",
		envFailContains: filepath.Base(srcFile),
	})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-inject-confirm-fail",
		SourceFS:      remoteA + ":" + srcFile,
		DestinationFS: remoteA + ":" + dstDir,
		PinnedWorkers: []string{worker.id},
	})
	s.Require().NoError(err, "create importer-style single-file task")

	final := s.waitTaskStatus(task.ID, 2*time.Minute, model.TaskStatusFailed)
	s.Assert().Contains(final.LastError, "confirm source",
		"an inconclusive type confirmation must fail the scan with a confirm error")
	s.Assert().Contains(final.LastError, "type:",
		"the confirm error must say the type could not be established")
	s.Assert().Equal(0, final.ShardsTotal, "no shard may be planned when the type is unknown")
	s.Assert().Empty(s.listShardsDB(task.ID), "a failed scan must leave zero shards")

	agentLogs := s.agentLogs(worker.handle)
	s.Assert().Contains(agentLogs, "injected /operations/fsinfo failure")
	s.Assert().Contains(agentLogs, "injected /operations/stat failure")

	s.Assert().False(s.serverLogHasMessage(task.ID, "scan: source is a single file, copying as file_list"),
		"the scan must not claim the file signal when the confirmation failed")
	s.Assert().False(s.serverLogHasMessage(task.ID, "scan: listing confirmed source is a single file, copying as file_list"),
		"the scan must not confirm a type it could not establish")
}
