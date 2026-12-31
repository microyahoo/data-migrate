package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// TestFileListSkipProgressCountsProcessedFiles pins the user-visible bug:
// with an incremental skip copy, a succeeded shard whose files were all
// skipped must advance the percentage. The Files counter stays the copied
// count (1/80), while pct must be high once the skipped shards are done and
// the only large transfer is still running.
func (s *E2ETestSuite) TestFileListSkipProgressCountsProcessedFiles() {
	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "progress-skip-src")
	dstDir := filepath.Join(s.mountB, "progress-skip-dst")

	const smallFiles = 79
	const largeSize = 16 << 20
	paths := make([]string, 0, smallFiles+1)
	srcFiles := make(map[string]string, smallFiles+1)
	dstFiles := make(map[string]string, smallFiles)
	const small = "small payload\n"
	for i := 0; i < smallFiles; i++ {
		name := fmt.Sprintf("f-%03d.txt", i)
		paths = append(paths, name)
		srcFiles[name] = small
		dstFiles[name] = small
	}
	large := "f-079.bin"
	paths = append(paths, large)
	s.writeTree(srcDir, srcFiles)
	s.writeTree(dstDir, dstFiles)
	s.Require().NoError(os.WriteFile(filepath.Join(srcDir, large), make([]byte, largeSize), 0o644))

	// 80 files / 4 per shard = 20 shards: 19 all-skipped shards and one shard
	// with 3 skipped files plus the 16 MiB transfer. There are two workers,
	// each capped at 8 shards, so at most 16 of the 20 shards run at once; the
	// queued skip shards complete immediately once a slot frees. The bandwidth
	// limit keeps the large transfer alive after the 19 fast shards finish.
	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:               "e2e-progress-skip",
		SourceFS:           remoteA + ":" + srcDir,
		DestinationFS:      remoteB + ":" + dstDir,
		FilterType:         "file_list",
		FilterPaths:        paths,
		FilesPerShard:      4,
		MaxShardsPerWorker: 8,
		ConflictPolicy:     "skip",
		BWLimit:            "1M",
		Transfers:          1,
	})
	s.Require().NoError(err, "create progress-skip task")

	// First prove the task actually reached the 19-done + 1-running window.
	// ShardsDone/ShardsRunning are independent of the pct tick, so this does
	// not pass just because the task is Running with zero shards done. If
	// bw_limit did not take effect the 16 MiB file finishes instantly and this
	// window may never appear; report that separately from a pct bug.
	intermediate := false
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); {
		current, getErr := s.serverClient.GetTask(ctx, task.ID)
		if getErr == nil && current != nil {
			if current.Status == model.TaskStatusRunning && current.ShardsDone >= 19 && current.ShardsRunning >= 1 {
				s.T().Logf("intermediate: pct=%d files_done=%d/ %d shards_done=%d running=%d",
					current.ProgressPct, current.FilesDone, current.TotalFiles, current.ShardsDone, current.ShardsRunning)
				intermediate = true
				break
			}
			if current.Status == model.TaskStatusCompleted || current.Status == model.TaskStatusFailed {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	s.Require().True(intermediate, "did not observe the 19-done + 1-running window (bw_limit may not have taken effect)")

	deadline := time.Now().Add(3 * time.Minute)
	var last *model.Task
	observed := false
	for time.Now().Before(deadline) {
		current, getErr := s.serverClient.GetTask(ctx, task.ID)
		if getErr == nil && current != nil {
			last = current
			// Progress is published on a periodic tick, so ShardsDone can be
			// ahead of Pct for up to one interval. Keep polling while the
			// large transfer is still running instead of sampling once.
			if current.Status == model.TaskStatusRunning && current.ShardsDone >= 19 && current.ProgressPct >= 95 {
				s.T().Logf("observed high pct: pct=%d files_done=%d/%d shards_done=%d running=%d",
					current.ProgressPct, current.FilesDone, current.TotalFiles, current.ShardsDone, current.ShardsRunning)
				s.Assert().LessOrEqual(current.FilesDone, int64(1),
					"Files must remain the copied count, not processed count")
				s.Assert().Less(current.ProgressPct, 100,
					"pct must not reach 100 while the large shard is still running")
				observed = true
				break
			}
			if current.Status == model.TaskStatusCompleted || current.Status == model.TaskStatusFailed {
				break
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	s.Require().True(observed, "did not observe pct >= 95 while the large file was running; last=%+v", last)

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.T().Logf("final: pct=%d files_done=%d shard_files_done=%d total_files=%d",
		final.ProgressPct, final.FilesDone, final.ShardFilesDone, final.TotalFiles)
	s.Assert().Equal(int64(1), final.FilesDone, "files_done stays the copied count")
	// pct and files are independent counters: the completed task reports 100%
	// while shard_files_done remains the single actually copied file.
	s.Assert().Equal(int64(1), final.ShardFilesDone, "shard_files_done stays copied")
	s.Assert().Equal(int64(80), final.TotalFiles, "total_files is the filter list size")
	s.Assert().Equal(100, final.ProgressPct, "completed task is 100%")

	info, statErr := os.Stat(filepath.Join(dstDir, large))
	s.Require().NoError(statErr, "large file should be copied")
	s.Assert().Equal(int64(largeSize), info.Size())
}
