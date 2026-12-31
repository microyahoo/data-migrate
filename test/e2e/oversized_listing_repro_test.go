package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
	"github.com/microyahoo/dataflux/test/framework/testenv"
)

// oversizedRootEntries is the number of immediate children in the source root.
// The production root had millions; a few hundred thousand real entries make
// rclone's operations/list take longer than the RC client timeout the test
// lowers below (see rcTimeout). Entries are empty directories: they make the
// listing expensive without making the transfer expensive, while the handful
// of real files below still exercise the copy path. Override with
// E2E_OVERSIZED_ENTRIES.
var oversizedRootEntries = func() int {
	if raw := os.Getenv("E2E_OVERSIZED_ENTRIES"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return 400_000
}()

// rcTimeout is the RC client timeout for the dedicated worker in this test.
// Production uses 30s; lowering it lets a real directory of a few hundred
// thousand entries reproduce the same timeout without materializing millions.
const rcTimeout = 2 * time.Second

// TestOversizedSourceRootListingRepro reproduces the production failure in
// images/list-fail.png:
//
//	list top-level: Agent command list_top_level failed:
//	rc call operations/list: Post "http://127.0.0.1:5572/operations/list":
//	context deadline exceeded (Client.Timeout exceeded while awaiting headers)
//
// A sync task with an oversized source root is listed through rclone's RC
// operations/list. That call materializes the whole directory as one JSON
// response and goes through the Agent's shared HTTP client. On a large enough
// root it does not answer before the client timeout, so the scan fails before
// creating any shard and the task ends failed with 0 shards / 0 files copied.
//
// This case builds a real source root on the local filesystem and runs the
// task with the production configuration (no filter type, no raised limits).
// It asserts the task completes and copies the real files. Before the fix it
// fails with the exact error above; the fix streams the listing on the source
// Agent instead of round-tripping it through the RC call.
//
// The dedicated worker gets DATAFLUX_RC_TIMEOUT=2s; the source root is real,
// only the threshold is scaled down so the case does not need millions of
// entries. Skipped unless RUN_OVERSIZED_LISTING_REPRO=true.
//
//	RUN_E2E=true RUN_OVERSIZED_LISTING_REPRO=true go test ./test/e2e \
//	  -run 'TestE2ESuite/TestOversizedSourceRootListingRepro' -v
func (s *E2ETestSuite) TestOversizedSourceRootListingRepro() {
	if os.Getenv("RUN_OVERSIZED_LISTING_REPRO") != "true" {
		s.T().Skip("reproduction only; set RUN_OVERSIZED_LISTING_REPRO=true (needs RUN_E2E=true) to run")
	}
	ctx := context.Background()

	// A dedicated worker so the shortened RC timeout cannot affect other cases.
	// It inherits the suite-wide DATAFLUX_MAX_TOP_LEVEL_ENTRIES (50): with the
	// fix, a sync root over the cap goes to produceScanManifest (only landing
	// and insight fall back to a whole-root shard), so truncation is exactly
	// what turns this case into manifest shards. Raising the cap above the
	// fixture would skip that branch and defeat the test.
	const workerID = "e2e-worker-oversized"
	agent, err := s.env.StartAgent(ctx, &testenv.AgentConfig{
		WorkerID: workerID,
		Region:   regionACode,
		ExtraEnv: map[string]string{"DATAFLUX_RC_TIMEOUT": rcTimeout.String()},
	})
	s.Require().NoError(err, "start oversized-listing worker")
	s.agentHandles = append(s.agentHandles, agent)
	s.Require().NoError(s.serverClient.WaitForWorkerOnline(ctx, workerID, 30*time.Second))
	s.Require().NoError(s.serverClient.WaitForWorkerSchedulable(ctx, workerID, 60*time.Second))

	// Real source root: a flat directory with many entries plus a few files.
	base := s.T().TempDir()
	srcDir := filepath.Join(base, "src", "tree")
	dstDir := filepath.Join(base, "dst", "out")
	s.Require().NoError(os.MkdirAll(srcDir, 0o755))
	s.Require().NoError(os.MkdirAll(dstDir, 0o755))
	start := time.Now()
	for i := 0; i < oversizedRootEntries; i++ {
		s.Require().NoError(os.Mkdir(filepath.Join(srcDir, fmt.Sprintf("d-%07d", i)), 0o755))
		if i > 0 && i%100_000 == 0 {
			s.T().Logf("created %d/%d source entries to %s in %s", i, oversizedRootEntries, srcDir, time.Since(start).Round(time.Second))
		}
	}
	files := map[string]string{
		"data/f-000.txt": "file 0\n",
		"data/f-001.txt": "file 1\n",
		"data/f-002.txt": "file 2\n",
	}
	s.Require().NoError(os.MkdirAll(filepath.Join(srcDir, "data"), 0o755))
	for name, content := range files {
		s.Require().NoError(os.WriteFile(filepath.Join(srcDir, name), []byte(content), 0o644))
	}
	s.T().Logf("source tree ready: %d entries in %s", oversizedRootEntries+1, time.Since(start).Round(time.Second))

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-oversized-listing-repro",
		SourceFS:      srcDir,
		DestinationFS: dstDir,
		PinnedWorkers: []string{workerID},
		// 生产配置：不限（FilterAll），扫描自动列举源根一级条目。
	})
	s.Require().NoError(err, "create sync task")

	// Pre-fix the task ends failed with the production error; report that
	// immediately instead of waiting out a "completed" timeout.
	final := s.waitTerminal(task.ID, 10*time.Minute)
	s.Require().Equal(model.TaskStatusCompleted, final.Status,
		"task should complete after streaming the oversized listing: status=%s last_error=%q",
		final.Status, final.LastError)

	s.assertShardsConsistent(task.ID)
	s.Assert().True(final.ManifestMode, "task must be manifest-backed")
	s.Assert().Equal("scan", final.ManifestSource, "manifest is generated by the scan, not uploaded")
	s.Assert().Equal(model.FilterFileList, final.FilterType, "manifest shards carry file paths")

	shards := s.listShardsDB(task.ID)
	s.Require().NotEmpty(shards)
	for _, shard := range shards {
		s.Assert().NotEmpty(shard.ManifestPath, "every shard must carry a manifest path")
	}
	s.assertCopied(task.ID, dstDir, files)
}

// waitTerminal polls until the task reaches completed/failed/canceled, so a
// pre-fix failure reports the production error immediately.
func (s *E2ETestSuite) waitTerminal(taskID string, timeout time.Duration) *model.Task {
	ctx := context.Background()
	deadline := time.Now().Add(timeout)
	for {
		task, err := s.serverClient.GetTask(ctx, taskID)
		s.Require().NoError(err, "get task %s", taskID)
		switch task.Status {
		case model.TaskStatusCompleted, model.TaskStatusFailed, model.TaskStatusCanceled:
			return task
		}
		if time.Now().After(deadline) {
			s.Require().Fail("task did not reach a terminal state",
				"task %s after %s: status=%s last_error=%q", taskID, timeout, task.Status, task.LastError)
			return task
		}
		time.Sleep(250 * time.Millisecond)
	}
}
