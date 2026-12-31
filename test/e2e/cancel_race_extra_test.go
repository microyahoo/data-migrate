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

type cancelNearCompletionCase struct {
	name       string
	smallFiles int
	bigSize    int64
	bwLimit    string
}

// TestCancelNearCompletionRace cancels tasks that have already completed all
// but their last (large) file. B-1's failure mode was that a graceful
// rclone stop exit 0 left the in-flight attempt succeeded, so the task
// finalized as completed despite the user's cancel. Assert the final state is
// canceled even when the cancel is issued at 95%/90%/98% file progress.
func (s *E2ETestSuite) TestCancelNearCompletionRace() {
	ctx := context.Background()
	cases := []cancelNearCompletionCase{
		{name: "19-small-plus-8mib", smallFiles: 19, bigSize: 8 << 20, bwLimit: "512K"},
		{name: "9-small-plus-16mib", smallFiles: 9, bigSize: 16 << 20, bwLimit: "1M"},
		{name: "49-small-plus-12mib", smallFiles: 49, bigSize: 12 << 20, bwLimit: "512K"},
	}
	for _, tc := range cases {
		tc := tc
		s.Run(tc.name, func() {
			srcDir := filepath.Join(s.mountA1, "cancel-near-"+tc.name+"-src")
			dstDir := filepath.Join(s.mountA2, "cancel-near-"+tc.name+"-dst")

			small := make(map[string]string, tc.smallFiles)
			paths := make([]string, 0, tc.smallFiles+1)
			for i := 0; i < tc.smallFiles; i++ {
				name := fmt.Sprintf("small-%03d.txt", i)
				small[name] = fmt.Sprintf("small file %d\n", i)
				paths = append(paths, name)
			}
			s.writeTree(srcDir, small)
			const bigName = "large.bin"
			s.Require().NoError(os.WriteFile(filepath.Join(srcDir, bigName), make([]byte, tc.bigSize), 0o644))
			paths = append(paths, bigName)

			task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
				Name:          "e2e-cancel-near-" + tc.name,
				SourceFS:      remoteA + ":" + srcDir,
				DestinationFS: remoteA + ":" + dstDir,
				FilterType:    "file_list",
				FilterPaths:   paths,
				FilesPerShard: 1,
				BWLimit:       tc.bwLimit,
				Transfers:     1,
			})
			s.Require().NoError(err, "create near-completion cancel task")

			targetPct := tc.smallFiles * 100 / (tc.smallFiles + 1)
			deadline := time.Now().Add(60 * time.Second)
			var observed *model.Task
			for time.Now().Before(deadline) {
				current, getErr := s.serverClient.GetTask(ctx, task.ID)
				if getErr == nil && current != nil {
					if current.Status == model.TaskStatusRunning &&
						current.ProgressPct >= targetPct && current.ShardsRunning >= 1 {
						observed = current
						break
					}
					if current.Status == model.TaskStatusCompleted || current.Status == model.TaskStatusFailed {
						observed = current
						break
					}
				}
				time.Sleep(100 * time.Millisecond)
			}
			s.Require().NotNil(observed, "never observed near-completion state")
			s.Require().Equal(model.TaskStatusRunning, observed.Status,
				"task finished before cancel; pct=%d shards_done=%d running=%d",
				observed.ProgressPct, observed.ShardsDone, observed.ShardsRunning)
			s.T().Logf("observed near completion: pct=%d shards_done=%d/%d shards_running=%d",
				observed.ProgressPct, observed.ShardsDone, observed.ShardsTotal, observed.ShardsRunning)

			code, body := s.serverClient.StopTask(ctx, task.ID)
			s.Require().Equal(200, code, "stop should be accepted while near completion, body=%s", body)

			final := s.waitTaskStatus(task.ID, 60*time.Second,
				model.TaskStatusCanceled, model.TaskStatusCompleted, model.TaskStatusFailed)
			s.Require().Equal(model.TaskStatusCanceled, final.Status,
				"near-completion cancel must not finalize as %s (last_error=%q)", final.Status, final.LastError)
			s.Assert().LessOrEqual(final.FilesDone, int64(tc.smallFiles),
				"the unfinished large file must not be counted as copied")

			canceledShards := 0
			for _, sh := range s.listShardsDB(task.ID) {
				if sh.Status == model.ShardStatusCanceled {
					canceledShards++
				}
				s.Assert().False(sh.Status.IsActive(), "shard %s must be terminal after task cancellation", sh.ID)
			}
			s.Assert().Positive(canceledShards, "the in-flight last shard should be canceled")
		})
	}
}

type listFirstCancelCase struct {
	name          string
	dirs          int
	filesPerDir   int
	filesPerShard int
}

func listFirstCancelTree(dirs, filesPerDir int) map[string]string {
	files := make(map[string]string, dirs*filesPerDir)
	for d := 0; d < dirs; d++ {
		for i := 0; i < filesPerDir; i++ {
			files[fmt.Sprintf("d%03d/f%03d.txt", d, i)] = fmt.Sprintf("dir %d file %d\n", d, i)
		}
	}
	return files
}

// TestListFirstCancelWhileListing cancels a list-first copy task after its
// list phase started but before it committed. The source is SFTP-enabled
// region-b with worker-b drained, so worker-a runs the listing through the
// remote's SFTP backend: that gives a deterministic listing window and also
// exercises the cross-region list path. The task must finish canceled and not
// remain stuck in listing.
func (s *E2ETestSuite) TestListFirstCancelWhileListing() {
	ctx := context.Background()
	worker, err := s.serverClient.SetWorkerSchedulingDisabled(ctx, s.workerB, true)
	s.Require().NoError(err, "disable worker-b scheduling")
	s.Require().True(worker.SchedulingDisabled)
	s.T().Cleanup(func() {
		_, err := s.serverClient.SetWorkerSchedulingDisabled(context.Background(), s.workerB, false)
		s.Assert().NoError(err, "re-enable worker-b scheduling")
		s.Assert().NoError(
			s.serverClient.WaitForWorkerSchedulable(context.Background(), s.workerB, 30*time.Second),
			"worker-b should become schedulable again",
		)
	})

	cases := []listFirstCancelCase{
		{name: "listing-400", dirs: 20, filesPerDir: 20, filesPerShard: 100},
		{name: "listing-1600", dirs: 40, filesPerDir: 40, filesPerShard: 400},
	}
	for _, tc := range cases {
		tc := tc
		s.Run(tc.name, func() {
			srcDir := filepath.Join(s.mountB, "listfirst-cancel-"+tc.name+"-src")
			dstDir := filepath.Join(s.mountA2, "listfirst-cancel-"+tc.name+"-dst")
			s.writeTree(srcDir, listFirstCancelTree(tc.dirs, tc.filesPerDir))

			task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
				Name:          "e2e-listfirst-cancel-" + tc.name,
				SourceFS:      remoteB + ":" + srcDir,
				DestinationFS: remoteA + ":" + dstDir,
				ListFirstCopy: true,
				FilterType:    "all",
				FilesPerShard: tc.filesPerShard,
			})
			s.Require().NoError(err, "create list-first cancel task")

			deadline := time.Now().Add(30 * time.Second)
			var listing *model.Task
			var last *model.Task
			for time.Now().Before(deadline) {
				current, getErr := s.serverClient.GetTask(ctx, task.ID)
				if getErr == nil && current != nil {
					last = current
					if current.Status == model.TaskStatusImporting && current.ManifestState == model.ManifestStateListing {
						listing = current
						break
					}
					if current.Status == model.TaskStatusRunning || current.Status == model.TaskStatusCompleted ||
						current.Status == model.TaskStatusFailed || current.Status == model.TaskStatusCanceled {
						break
					}
				}
				time.Sleep(10 * time.Millisecond)
			}
			s.Require().NotNil(listing,
				"did not observe the list-first task in manifest listing state; last=%+v", last)
			s.T().Logf("observed listing: status=%s manifest_state=%s produced_shards=%d",
				listing.Status, listing.ManifestState, listing.ManifestProducedShards)

			code, body := s.serverClient.StopTask(ctx, task.ID)
			s.Require().Equal(200, code, "stop should be accepted during listing, body=%s", body)

			final := s.waitTaskStatus(task.ID, 60*time.Second,
				model.TaskStatusCanceled, model.TaskStatusCompleted, model.TaskStatusFailed)
			s.Require().Equal(model.TaskStatusCanceled, final.Status,
				"list-first task canceled while listing must finalize canceled, got %s (last_error=%q)",
				final.Status, final.LastError)
			s.Assert().NotEqual(model.ManifestStateListing, final.ManifestState,
				"a canceled list-first task must not remain in listing state")

			for _, sh := range s.listShardsDB(task.ID) {
				s.Assert().False(sh.Status.IsActive(), "shard %s must be terminal after cancellation", sh.ID)
			}
		})
	}
}
