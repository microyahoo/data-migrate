package e2e

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// TestServerHealthy 验证两个 worker 都 online 且 healthy（region 已知、
// remote 配置下发完成）。这是真实拓扑搭建成功的基本证明。
func (s *E2ETestSuite) TestServerHealthy() {
	ctx := context.Background()

	workers, err := s.serverClient.ListWorkers(ctx)
	s.Require().NoError(err, "should be able to list workers")
	s.Assert().Len(workers, 2, "should have 2 workers registered")

	byID := map[string]*model.Worker{}
	for _, w := range workers {
		byID[w.ID] = w
	}

	for _, id := range []string{s.workerA, s.workerB} {
		w := byID[id]
		s.Require().NotNil(w, "worker %s should be registered", id)
		s.Assert().Equal(model.WorkerStatusOnline, w.Status, "worker %s online", id)
		s.Assert().Equal("healthy", w.HealthState, "worker %s healthy", id)
		s.T().Logf("Worker %s: status=%s health=%s region=%s", w.ID, w.Status, w.HealthState, w.Region)
	}
}

// TestSameRegionAndSameMountpointCopy 同 region 真实搬数据：在 region-a 的挂载目录放文件，建
// local→local 的 sync task（source 和 dest 都在 region-a），等任务完成，断言
// 目标文件存在且内容一致。
func (s *E2ETestSuite) TestSameRegionAndSameMountpointCopy() {
	ctx := context.Background()

	// 源在 mountA、目标在 mountA——同 region 的相同挂载点（同一 remote）。
	srcDir := filepath.Join(s.mountA1, "same-region-same-mountpoint-src")
	dstDir := filepath.Join(s.mountA1, "same-region-same-mountpoint-dst")
	s.Require().NoError(os.MkdirAll(srcDir, 0755))
	content := []byte("same-region same-mountpoint payload\n")
	s.Require().NoError(os.WriteFile(filepath.Join(srcDir, "data.txt"), content, 0644))

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-same-region-same-mountpoint",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create same-region same-mountpoint task")
	s.T().Logf("Task created: %s", task.ID)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete")

	// 分片数三方一致且都 succeeded；同 region 每片都走本地直搬。
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)

	// 期望 == 目标端实际（遍历落盘）== 任务汇报：文件数、字节数、内容
	s.assertCopied(task.ID, dstDir, map[string]string{"data.txt": string(content)})
}

// TestSameRegionCopy 同 region 真实搬数据：在 region-a 的挂载目录放文件，建
// local→local 的 sync task（source 和 dest 都在 region-a），等任务完成，断言
// 目标文件存在且内容一致。
func (s *E2ETestSuite) TestSameRegionCopy() {
	ctx := context.Background()

	// 源在 mountA、目标在 mountA2——同 region 的两个不同挂载点（同一 remote）。
	srcDir := filepath.Join(s.mountA1, "same-region-src")
	dstDir := filepath.Join(s.mountA2, "same-region-dst")
	s.Require().NoError(os.MkdirAll(srcDir, 0755))
	content := []byte("same-region payload\n")
	s.Require().NoError(os.WriteFile(filepath.Join(srcDir, "data.txt"), content, 0644))

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-same-region",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create same-region task")
	s.T().Logf("Task created: %s", task.ID)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete")

	// 分片数三方一致且都 succeeded；同 region 每片都走本地直搬。
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)

	// 期望 == 目标端实际（遍历落盘）== 任务汇报：文件数、字节数、内容
	s.assertCopied(task.ID, dstDir, map[string]string{"data.txt": string(content)})
}

// TestCrossRegionCopy 跨 region 真实搬数据：源在 region-a 挂载目录，目标在
// region-b 挂载目录。两端分属不同 region，scheduler 需要经 SFTP 桥接——一端
// worker 本地读/写，另一端经 SFTP 访问。等任务完成后断言数据落到 region-b。
func (s *E2ETestSuite) TestCrossRegionCopy() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "cross-region-src") // region-a
	dstDir := filepath.Join(s.mountB, "cross-region-dst")  // region-b
	s.Require().NoError(os.MkdirAll(srcDir, 0755))
	content := []byte("cross-region payload via sftp\n")
	s.Require().NoError(os.WriteFile(filepath.Join(srcDir, "data.txt"), content, 0644))

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-cross-region",
		SourceFS:      remoteA + ":" + srcDir, // region-a
		DestinationFS: remoteB + ":" + dstDir, // region-b
	})
	s.Require().NoError(err, "create cross-region task")
	s.T().Logf("Task created: %s", task.ID)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"cross-region task should complete")

	// 分片数三方一致且都 succeeded；跨 region 每片都经 SFTP 桥接。
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsSFTP(task.ID)

	s.assertCopied(task.ID, dstDir, map[string]string{"data.txt": string(content)})
}
