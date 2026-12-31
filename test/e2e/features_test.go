package e2e

import (
	"context"
	"path/filepath"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// TestInsightTask insight 任务只分析源端、不搬数据，断言运行历史里统计到文件数。
func (s *E2ETestSuite) TestInsightTask() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "insight-src")
	// 用显式已知大小的内容，便于精确断言总字节数。
	files := map[string]string{
		"a.txt":     "aaaa",       // 4 bytes
		"b.txt":     "bbbbbb",     // 6 bytes
		"sub/c.txt": "cccccccccc", // 10 bytes
	}
	s.writeTree(srcDir, files)

	// 期望值取自源端实际落盘结果（遍历统计），并与写入的内容交叉核对。
	s.assertDestMatches(srcDir, files)
	wantFiles, wantBytes := sumSizes(s.scanDir(srcDir)) // 3 个文件 / 20 字节

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		TaskType: "insight",
		Name:     "e2e-insight",
		SourceFS: remoteA + ":" + srcDir,
	})
	s.Require().NoError(err, "create insight task")
	s.Assert().Equal(model.TaskTypeInsight, task.TaskType)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"insight task should complete")
	s.assertShardsConsistent(task.ID)

	// 统计结果落在 insight 运行历史里。
	var runs []clients.InsightRun
	s.Require().Eventually(func() bool {
		r, err := s.serverClient.GetInsightRuns(ctx, task.ID)
		if err != nil || len(r) == 0 {
			return false
		}
		runs = r
		return true
	}, 30*time.Second, 500*time.Millisecond, "insight run should be recorded")

	var totalFiles, totalBytes int64
	for _, r := range runs {
		totalFiles += r.FilesDone
		totalBytes += r.BytesDone
	}
	s.Assert().Equal(wantFiles, totalFiles, "insight should count %d files", wantFiles)
	s.Assert().Equal(wantBytes, totalBytes, "insight should sum %d bytes", wantBytes)
}

// TestConflictPolicySkip conflict_policy=skip 时，目标已存在的同名文件不被覆盖。
func (s *E2ETestSuite) TestConflictPolicySkip() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "skip-src")
	dstDir := filepath.Join(s.mountA2, "skip-dst")
	s.writeTree(srcDir, map[string]string{
		"existing.txt": "SOURCE content\n",
		"new.txt":      "brand new\n",
	})
	// 目标预置一个同名文件，内容与源不同——skip 策略下应保持原样。
	s.writeTree(dstDir, map[string]string{
		"existing.txt": "DEST original\n",
	})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:           "e2e-conflict-skip",
		SourceFS:       remoteA + ":" + srcDir,
		DestinationFS:  remoteA + ":" + dstDir,
		ConflictPolicy: "skip",
	})
	s.Require().NoError(err, "create skip task")
	s.Assert().Equal(model.ConflictSkip, task.ConflictPolicy)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	// 目标端实际：existing.txt 保持预置内容（未被覆盖），new.txt 被拷过去，不多不少。
	s.assertDestMatches(dstDir, map[string]string{
		"existing.txt": "DEST original\n",
		"new.txt":      "brand new\n",
	})
	// 任务汇报只计真正传输的 new.txt；被 skip 的 existing.txt 不计入文件数/字节数。
	s.assertTransferStats(task.ID, map[string]string{"new.txt": "brand new\n"})
}

// TestPinnedWorkers task 指定 pinned_workers 时，shard 只分配给指定 worker。
func (s *E2ETestSuite) TestPinnedWorkers() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "pinned-src")
	dstDir := filepath.Join(s.mountA2, "pinned-dst")
	// 多文件 + 子目录，让任务切成多个分片，才能验证“每个”分片都 pin 对。
	files := map[string]string{
		"f0.txt":     "payload 0\n",
		"f1.txt":     "payload 1\n",
		"sub/f2.txt": "payload 2\n",
		"sub/f3.txt": "payload 3\n",
	}
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-pinned",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		PinnedWorkers: []string{s.workerA},
	})
	s.Require().NoError(err, "create pinned task")
	s.Assert().Equal([]string{s.workerA}, task.PinnedWorkers)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	// 断言：每个分片都分配给了 workerA（不是只看第一个分片）。
	s.assertAllShardsPinnedTo(task.ID, s.workerA)
	s.assertCopied(task.ID, dstDir, files)
}

// TestDryRun dry_run 任务模拟但不真正搬数据：task 正常完成，但目标目录为空。
func (s *E2ETestSuite) TestDryRun() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "dryrun-src")
	dstDir := filepath.Join(s.mountA2, "dryrun-dst")
	s.writeTree(srcDir, map[string]string{"f.txt": "should not be copied\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-dryrun",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		DryRun:        true,
	})
	s.Require().NoError(err, "create dry-run task")
	s.Assert().True(task.DryRun)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"dry-run task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	// 目标端实际：0 个文件 / 0 字节（dry_run 不真正搬数据）。
	s.assertDestMatches(dstDir, map[string]string{})
	// rclone --dry-run 照常把"将要传输"的文件计入 stats，所以汇报的文件数/字节数
	// 等于预计传输量（而不是 0），只是目标端没有真正落地。
	s.assertTransferStats(task.ID, map[string]string{"f.txt": "should not be copied\n"})
}
