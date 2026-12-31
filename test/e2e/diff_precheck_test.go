package e2e

import (
	"context"
	"path/filepath"
	"time"

	"github.com/microyahoo/dataflux/test/framework/clients"
)

// TestDiffPrecheckCopiesOnlySourceOnlyFiles 覆盖 sync 任务的 diff_precheck 完整链路：
// 先对比源/目标清单，只把源端独有文件拆成分片并拷贝，目标端已有文件保持不变。
func (s *E2ETestSuite) TestDiffPrecheckCopiesOnlySourceOnlyFiles() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "diff-precheck-src")
	dstDir := filepath.Join(s.mountA2, "diff-precheck-dst")
	s.writeTree(srcDir, map[string]string{
		"same.txt":     "same\n",
		"only-src.txt": "src\n",
	})
	s.writeTree(dstDir, map[string]string{
		"same.txt":     "same\n",
		"only-dst.txt": "dst\n",
	})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:           "e2e-diff-precheck",
		SourceFS:       remoteA + ":" + srcDir,
		DestinationFS:  remoteA + ":" + dstDir,
		ConflictPolicy: "skip",
		DiffPrecheck:   true,
	})
	s.Require().NoError(err, "create diff precheck task")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.Assert().True(final.DiffPrecheck, "task must keep diff_precheck enabled")
	s.Assert().NotEmpty(final.DiffPrecheckTaskID, "internal diff child task must be recorded")
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertDestMatches(dstDir, map[string]string{
		"same.txt":     "same\n",
		"only-src.txt": "src\n",
		"only-dst.txt": "dst\n",
	})
	s.assertTransferStats(task.ID, map[string]string{"only-src.txt": "src\n"})
}
