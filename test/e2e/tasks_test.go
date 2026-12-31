package e2e

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// writeFiles 在 dir 下按 relPath→content 写入文件（含子目录），返回绝对 srcDir。
func (s *E2ETestSuite) writeTree(dir string, files map[string]string) {
	for rel, content := range files {
		p := filepath.Join(dir, rel)
		s.Require().NoError(os.MkdirAll(filepath.Dir(p), 0755))
		s.Require().NoError(os.WriteFile(p, []byte(content), 0644))
	}
}

// TestMultiFileNestedCopy 同 region 拷贝多文件 + 嵌套子目录，逐一校验目录树。
func (s *E2ETestSuite) TestMultiFileNestedCopy() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "nested-src")
	dstDir := filepath.Join(s.mountA2, "nested-dst")
	files := map[string]string{
		"a.txt":           "root file a\n",
		"b.txt":           "root file b\n",
		"sub/c.txt":       "nested c\n",
		"sub/deep/d.txt":  "deeply nested d\n",
		"sub/deep/e.json": `{"k":"v"}`,
	}
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-multi-file",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create multi-file task")

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete")

	// 分片数三方一致（DB/日志/task.ShardsTotal）且都 succeeded；每片走本地直搬。
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertCopied(task.ID, dstDir, files)
}

// TestMultiFileNestedCopyCrossRegion 跨 region（经 SFTP）拷贝多文件 + 嵌套子目录。
// 源在 region-a、目标在 region-b，断言走的是 SFTP 而非本地直搬，且目录树完整落地。
func (s *E2ETestSuite) TestMultiFileNestedCopyCrossRegion() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "nested-xr-src") // region-a
	dstDir := filepath.Join(s.mountB, "nested-xr-dst")  // region-b
	files := map[string]string{
		"a.txt":           "root file a\n",
		"b.txt":           "root file b\n",
		"sub/c.txt":       "nested c\n",
		"sub/deep/d.txt":  "deeply nested d\n",
		"sub/deep/e.json": `{"k":"v"}`,
	}
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-multi-file-xr",
		SourceFS:      remoteA + ":" + srcDir, // region-a
		DestinationFS: remoteB + ":" + dstDir, // region-b
	})
	s.Require().NoError(err, "create cross-region multi-file task")

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete")

	// 分片数三方一致且都 succeeded；每片都经 SFTP 桥接（不是只看第一个分片）。
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsSFTP(task.ID)

	s.assertCopied(task.ID, dstDir, files)
}

// TestTaskListAndGet 建多个 task 后，ListTasks 能查到、GetTask 字段正确。
func (s *E2ETestSuite) TestTaskListAndGet() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "listget-src")
	dstDir := filepath.Join(s.mountA2, "listget-dst")
	files := map[string]string{"f.txt": "x\n"}
	s.writeTree(srcDir, files)

	created := map[string]bool{}
	var createdIDs []string
	for i := 0; i < 3; i++ {
		name := fmt.Sprintf("e2e-list-%d", i)
		task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
			Name:          name,
			SourceFS:      remoteA + ":" + srcDir,
			DestinationFS: remoteA + ":" + fmt.Sprintf("%s-%d", dstDir, i),
		})
		s.Require().NoError(err, "create task %s", name)
		created[task.ID] = true
		createdIDs = append(createdIDs, task.ID)

		// GetTask 返回的字段应与创建时一致
		got, err := s.serverClient.GetTask(ctx, task.ID)
		s.Require().NoError(err, "get task %s", task.ID)
		s.Assert().Equal(task.ID, got.ID)
		s.Assert().Equal(name, got.Name)
		s.Assert().Equal(remoteA+":"+srcDir, got.SourceFS)
		s.Assert().Equal(remoteA+":"+fmt.Sprintf("%s-%d", dstDir, i), got.DestinationFS)
	}

	tasks, err := s.serverClient.ListTasks(ctx, nil)
	s.Require().NoError(err, "list tasks")
	found := 0
	for _, t := range tasks {
		if created[t.ID] {
			found++
		}
	}
	s.Assert().Equal(3, found, "all 3 created tasks should appear in list")

	// 3 个任务都会真实搬数据：等完成后逐个校验目标端与汇报的文件数/字节数。
	for i, id := range createdIDs {
		s.Require().NoError(
			s.serverClient.WaitForTaskStatus(ctx, id, model.TaskStatusCompleted, 2*time.Minute),
			"task %s should complete", id)
		s.assertShardsConsistent(id)
		s.assertAllShardsLocal(id)
		s.assertCopied(id, fmt.Sprintf("%s-%d", dstDir, i), files)
	}
}

// TestCancelTask 取消一个运行中的任务，断言其进入 canceling/canceled。
func (s *E2ETestSuite) TestCancelTask() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "cancel-src")
	dstDir := filepath.Join(s.mountA2, "cancel-dst")
	// 放多一点文件，让任务有机会处于运行态时被取消。
	files := map[string]string{}
	for i := 0; i < 20; i++ {
		files[fmt.Sprintf("f%02d.txt", i)] = fmt.Sprintf("payload %d\n", i)
	}
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-cancel",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task to cancel")

	s.Require().NoError(s.serverClient.CancelTask(ctx, task.ID), "stop task")

	// 取消后应最终到 canceled（中间可能短暂 canceling）。
	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCanceled, 1*time.Minute),
		"task should reach canceled")
}

// binaryPayload 返回一组覆盖边界的二进制文件：空文件、1 字节、含 NUL/0xFF 等全部
// 256 种字节值、以及数 MiB 的伪随机数据（固定种子，可复现）。用于确认搬运后
// 文件数、每个文件大小、内容逐字节都与源端完全一致，而不只是小文本文件。
func binaryPayload() map[string]string {
	rng := rand.New(rand.NewSource(20261019))
	random := func(n int) string {
		b := make([]byte, n)
		rng.Read(b)
		return string(b)
	}
	allBytes := make([]byte, 256)
	for i := range allBytes {
		allBytes[i] = byte(i)
	}
	return map[string]string{
		"empty.bin":         "",
		"one.bin":           "\x00",
		"all-bytes.bin":     string(allBytes),
		"no-newline.txt":    "no trailing newline",
		"big/random-1m.bin": random(1 << 20),
		"big/random-5m.bin": random(5<<20 + 3), // 非整块大小，暴露截断/补齐问题
	}
}

// TestBinaryPayloadCopy 同 region 本地直搬二进制/空文件/MiB 级文件，三方核对。
func (s *E2ETestSuite) TestBinaryPayloadCopy() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "binary-src")
	dstDir := filepath.Join(s.mountA2, "binary-dst")
	files := binaryPayload()
	s.writeTree(srcDir, files)
	s.assertDestMatches(srcDir, files) // 先确认源端写入无误

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-binary",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create binary payload task")

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertCopied(task.ID, dstDir, files)
}

// TestBinaryPayloadCopyCrossRegion 跨 region 经 SFTP 搬二进制/空文件/MiB 级文件，三方核对。
func (s *E2ETestSuite) TestBinaryPayloadCopyCrossRegion() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "binary-xr-src") // region-a
	dstDir := filepath.Join(s.mountB, "binary-xr-dst")  // region-b
	files := binaryPayload()
	s.writeTree(srcDir, files)
	s.assertDestMatches(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-binary-xr",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteB + ":" + dstDir,
	})
	s.Require().NoError(err, "create cross-region binary payload task")

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 3*time.Minute),
		"task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsSFTP(task.ID)
	s.assertCopied(task.ID, dstDir, files)
}
