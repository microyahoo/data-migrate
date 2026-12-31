package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// TestScanRootFilesUseFilesFromRaw covers the mixed-root case at a size where
// the default inline batch stays well under every transport limit: root-level
// files from the scan must be marked known_files and copied through
// --files-from-raw, while directory shards keep the recursive IncludeRule
// representation.
//
// The suite lowers DATAFLUX_MAX_TOP_LEVEL_ENTRIES to 50, so this fixture stays
// on the inline scan path (6 root files + 2 directories); the scale case below
// raises the cap deliberately.
func (s *E2ETestSuite) TestScanRootFilesUseFilesFromRaw() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "known-files-src")
	dstDir := filepath.Join(s.mountA2, "known-files-dst")
	files := map[string]string{
		"root-1.txt":     "root one\n",
		"root-2.txt":     "root two\n",
		"root-3.txt":     "root three\n",
		"root-4.txt":     "root four\n",
		"root-5.txt":     "root five\n",
		"root-6.txt":     "root six\n",
		"dir-1/leaf.txt": "nested one\n",
		"dir-2/leaf.txt": "nested two\n",
	}
	s.Require().NoError(os.MkdirAll(srcDir, 0o755))
	s.Require().NoError(os.MkdirAll(dstDir, 0o755))
	for rel, content := range files {
		path := filepath.Join(srcDir, filepath.FromSlash(rel))
		s.Require().NoError(os.MkdirAll(filepath.Dir(path), 0o755))
		s.Require().NoError(os.WriteFile(path, []byte(content), 0o644))
	}

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-known-files",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		PinnedWorkers: []string{s.workerA},
	})
	s.Require().NoError(err, "create mixed-root sync task")

	final := s.waitTerminal(task.ID, 2*time.Minute)
	s.Require().Equal(model.TaskStatusCompleted, final.Status,
		"status=%s last_error=%q", final.Status, final.LastError)

	var pathShards, dirShards int
	for _, shard := range s.listShardsDB(task.ID) {
		switch {
		case len(shard.Paths) > 0:
			pathShards++
			s.Assert().True(shard.KnownFiles,
				"root-file shard %s must be marked known_files (paths=%v)", shard.ID, shard.Paths)
		case len(shard.Dirs) > 0:
			dirShards++
			s.Assert().False(shard.KnownFiles,
				"dir shard %s must keep the recursive IncludeRule representation", shard.ID)
		}
	}
	s.Require().Positive(pathShards, "mixed root must produce a root-file shard")
	s.Require().Positive(dirShards, "mixed root must produce directory shards")
	s.Assert().True(s.agentLogsContain("files-from spill"),
		"the Agent must copy the root-file shard through files-from-raw")

	s.assertShardsConsistent(task.ID)
	s.assertCopied(task.ID, dstDir, files)
}

// scaleRootFiles is large enough that the pre-fix IncludeRule representation
// (one rule per path, matched against every source entry) runs for hours, while
// the fixed files-from path copies in well under the timeout.
const scaleRootFiles = 100_000

// TestKnownFilesSpillScale is the performance regression for the production
// shape: a flat source root inside the inline scan range. It is opt-in because
// it materializes 100k files and raises two suite knobs:
//
//	RUN_E2E=true RUN_KNOWN_FILES_SCALE=true \
//	E2E_MAX_TOP_LEVEL_ENTRIES=200000 E2E_INLINE_BATCH_BYTES=1048576 \
//	go test ./test/e2e -run 'TestE2ESuite/TestKnownFilesSpillScale' -v
//
// Without the raised top-level cap the scan truncates at 50 entries and takes
// the manifest path, which is a different code path (and already covered by
// TestOversizedSourceRootListingRepro). Without the raised inline budget the
// server splits the root files into hundreds of small shards instead of the
// production-sized batches this case is meant to exercise.
func (s *E2ETestSuite) TestKnownFilesSpillScale() {
	if os.Getenv("RUN_KNOWN_FILES_SCALE") != "true" {
		s.T().Skip("set RUN_KNOWN_FILES_SCALE=true to run the 100k-file scale case")
	}
	if e2eInlineBatchBytes < 1<<20 {
		s.T().Skip("set E2E_INLINE_BATCH_BYTES=1048576 to exercise production-sized inline batches")
	}
	if e2eMaxTopLevelEntries <= scaleRootFiles+1 {
		s.T().Skipf("set E2E_MAX_TOP_LEVEL_ENTRIES above %d so the scan stays on the inline path", scaleRootFiles+1)
	}
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "known-files-scale-src")
	dstDir := filepath.Join(s.mountA2, "known-files-scale-dst")
	s.Require().NoError(os.MkdirAll(srcDir, 0o755))
	s.Require().NoError(os.MkdirAll(dstDir, 0o755))
	defer os.RemoveAll(srcDir)
	defer os.RemoveAll(dstDir)

	start := time.Now()
	for i := 0; i < scaleRootFiles; i++ {
		path := filepath.Join(srcDir, fmt.Sprintf("f-%06d", i))
		s.Require().NoError(os.WriteFile(path, nil, 0o644))
		if i > 0 && i%20_000 == 0 {
			s.T().Logf("created %d/%d root files in %s", i, scaleRootFiles, time.Since(start).Round(time.Second))
		}
	}
	s.Require().NoError(os.MkdirAll(filepath.Join(srcDir, "one-dir"), 0o755))
	s.Require().NoError(os.WriteFile(filepath.Join(srcDir, "one-dir", "inside.txt"), []byte("inside\n"), 0o644))
	s.T().Logf("source tree ready: %d entries in %s", scaleRootFiles+1, time.Since(start).Round(time.Second))

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-known-files-scale",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		PinnedWorkers: []string{s.workerA},
	})
	s.Require().NoError(err, "create scale sync task")

	final := s.waitTerminal(task.ID, 8*time.Minute)
	s.Require().Equal(model.TaskStatusCompleted, final.Status,
		"status=%s last_error=%q", final.Status, final.LastError)
	s.Assert().Equal(int64(scaleRootFiles+1), final.FilesDone, "task files_done")

	var covered int
	for _, shard := range s.listShardsDB(task.ID) {
		if len(shard.Paths) > 0 {
			covered += len(shard.Paths)
			s.Assert().True(shard.KnownFiles,
				"root-file shard %s must be marked known_files", shard.ID)
		}
	}
	s.Assert().Equal(scaleRootFiles, covered, "root-file shards must cover every file")
	s.Assert().True(s.agentLogsContain("files-from spill"),
		"the Agent must copy the root-file shards through files-from-raw")
	s.Assert().Equal(scaleRootFiles+1, len(s.scanDir(dstDir)), "destination file count")
	s.assertShardsConsistent(task.ID)
	s.T().Logf("scale task %s completed in %s", task.ID, time.Since(start).Round(time.Second))
}

// agentLogsContain reports whether any suite Agent wrote a line containing sub.
func (s *E2ETestSuite) agentLogsContain(sub string) bool {
	for _, handle := range s.agentHandles {
		logs, err := handle.GetLogs()
		if err != nil {
			continue
		}
		for _, entry := range parseStructuredLogs(logs) {
			if strings.Contains(entry.message(), sub) {
				return true
			}
		}
	}
	return false
}

// taskAgentLogsContain reports whether an Agent log line for one of taskID's
// attempts contains sub. Spill lines carry "attempt_id=<id>", so scoping by the
// task's attempt IDs keeps negative assertions independent of suite order and
// of other tasks that legitimately spill on the same shared Agents.
func (s *E2ETestSuite) taskAgentLogsContain(taskID, sub string) bool {
	attempts, err := s.dbClient.ListTaskAttemptIDs(context.Background(), taskID)
	s.Require().NoError(err, "list attempts for task %s", taskID)
	// A negative assertion ("the log must not contain X") would pass vacuously
	// if the task has no attempt rows to match against.
	s.Require().NotEmpty(attempts, "no shard attempts recorded for task %s; cannot check logs for %q", taskID, sub)

	readable := 0
	for _, handle := range s.agentHandles {
		logs, err := handle.GetLogs()
		if err != nil {
			continue
		}
		readable++
		for _, entry := range parseStructuredLogs(logs) {
			if !strings.Contains(entry.message(), sub) {
				continue
			}
			for _, id := range attempts {
				if entry.stringField("attempt_id") == id {
					return true
				}
			}
		}
	}
	s.Require().Positive(readable, "no Agent logs readable; cannot check logs for %q", sub)
	return false
}
