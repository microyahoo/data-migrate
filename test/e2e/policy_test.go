package e2e

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// 冲突策略映射到 rclone（见 internal/scheduler/scheduler.go）：
//
//	overwrite = --ignore-times，无条件重传覆盖，连内容相同的文件也再传一次
//	newest    = --update，只在源端 mtime 更新时覆盖，目标端更新的文件保持原样
//	skip      = --ignore-existing，目标端已存在的文件一律不动（见 TestConflictPolicySkip）
//	checksum  = --checksum，按内容校验和判断，能发现"大小和 mtime 都相同但内容不同"的文件

// conflictFixture 是冲突策略用例共用的两端布局：
//
//	same.txt   两端内容相同
//	differ.txt 两端内容不同、大小相同（newest 靠 mtime 区分，checksum 靠内容区分）
//	new.txt    只在源端，任何策略都应该拷过去
type conflictFixture struct {
	srcDir, dstDir string
}

func (s *E2ETestSuite) setupConflictFixture(name string) conflictFixture {
	srcDir := filepath.Join(s.mountA1, name+"-src")
	dstDir := filepath.Join(s.mountA2, name+"-dst")
	s.writeTree(srcDir, map[string]string{
		"same.txt":   "same\n",
		"differ.txt": "SRC1\n",
		"new.txt":    "brand new\n",
	})
	s.writeTree(dstDir, map[string]string{
		"same.txt":   "same\n",
		"differ.txt": "DST1\n",
	})
	return conflictFixture{srcDir, dstDir}
}

// setMtime 把文件的 mtime 设到 now 之前 ago 的时刻。now 由调用方传入，同一批
// 文件共用同一个基准时刻，避免多次 time.Now() 的细微差异让本应对齐的 mtime 不一致。
func (s *E2ETestSuite) setMtime(path string, now time.Time, ago time.Duration) {
	ts := now.Add(-ago)
	s.Require().NoError(os.Chtimes(path, ts, ts), "chtimes %s", path)
}

// runConflictTask 建一个指定冲突策略的同 region sync 任务并等它完成，返回任务。
func (s *E2ETestSuite) runConflictTask(name string, f conflictFixture, policy model.ConflictPolicy) *model.Task {
	ctx := context.Background()
	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:           "e2e-conflict-" + name,
		SourceFS:       remoteA + ":" + f.srcDir,
		DestinationFS:  remoteA + ":" + f.dstDir,
		ConflictPolicy: string(policy),
	})
	s.Require().NoError(err, "create %s task", policy)
	s.Assert().Equal(policy, task.ConflictPolicy)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"%s task should complete", policy)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	return task
}

// TestConflictPolicyOverwrite overwrite 无条件重传：两端 mtime 完全一致时，内容
// 不同的文件被覆盖，内容相同的文件也被重新传输并计入汇报。
func (s *E2ETestSuite) TestConflictPolicyOverwrite() {
	f := s.setupConflictFixture("overwrite")
	// 两端 mtime 对齐，排除"因为源端更新才覆盖"的可能。
	now := time.Now()
	for _, p := range []string{
		filepath.Join(f.srcDir, "same.txt"), filepath.Join(f.dstDir, "same.txt"),
		filepath.Join(f.srcDir, "differ.txt"), filepath.Join(f.dstDir, "differ.txt"),
		filepath.Join(f.srcDir, "new.txt"),
	} {
		s.setMtime(p, now, 48*time.Hour)
	}

	task := s.runConflictTask("overwrite", f, model.ConflictOverwrite)

	s.assertDestMatches(f.dstDir, map[string]string{
		"same.txt":   "same\n",
		"differ.txt": "SRC1\n", // 被覆盖
		"new.txt":    "brand new\n",
	})
	// 三个文件全部计入传输，包括内容没变的 same.txt。
	s.assertTransferStats(task.ID, map[string]string{
		"same.txt":   "same\n",
		"differ.txt": "SRC1\n",
		"new.txt":    "brand new\n",
	})
}

// TestConflictPolicyNewest newest 只在源端更新时覆盖：目标端 mtime 更新的文件保持
// 原内容，源端更新的文件被覆盖，内容相同的文件不重传。
func (s *E2ETestSuite) TestConflictPolicyNewest() {
	f := s.setupConflictFixture("newest")
	// 同一用例共用基准时刻，保证新旧关系只由 ago 决定。
	now := time.Now()
	// differ.txt：目标端比源端新，应保留 DST1。
	s.setMtime(filepath.Join(f.srcDir, "differ.txt"), now, 72*time.Hour)
	s.setMtime(filepath.Join(f.dstDir, "differ.txt"), now, 1*time.Hour)
	// same.txt：源端更新，但内容相同，--update 不重传。
	s.setMtime(filepath.Join(f.srcDir, "same.txt"), now, 1*time.Hour)
	s.setMtime(filepath.Join(f.dstDir, "same.txt"), now, 72*time.Hour)

	task := s.runConflictTask("newest", f, model.ConflictNewest)

	s.assertDestMatches(f.dstDir, map[string]string{
		"same.txt":   "same\n",
		"differ.txt": "DST1\n", // 目标端更新，保持不动
		"new.txt":    "brand new\n",
	})
	// 只有目标端原本不存在的 new.txt 被传输。
	s.assertTransferStats(task.ID, map[string]string{"new.txt": "brand new\n"})
}

// TestConflictPolicyChecksum checksum 按内容判断：大小和 mtime 都相同但内容不同的
// 文件会被覆盖（默认的 size+mtime 比较会漏掉它），内容相同的文件不重传。
func (s *E2ETestSuite) TestConflictPolicyChecksum() {
	f := s.setupConflictFixture("checksum")
	// 两端 mtime 对齐，使 size+mtime 比较认为 differ.txt 没有变化。
	now := time.Now()
	for _, p := range []string{
		filepath.Join(f.srcDir, "same.txt"), filepath.Join(f.dstDir, "same.txt"),
		filepath.Join(f.srcDir, "differ.txt"), filepath.Join(f.dstDir, "differ.txt"),
		filepath.Join(f.srcDir, "new.txt"),
	} {
		s.setMtime(p, now, 48*time.Hour)
	}

	task := s.runConflictTask("checksum", f, model.ConflictChecksum)

	s.assertDestMatches(f.dstDir, map[string]string{
		"same.txt":   "same\n",
		"differ.txt": "SRC1\n", // 内容不同，被覆盖
		"new.txt":    "brand new\n",
	})
	// same.txt 内容相同，不计入传输。
	s.assertTransferStats(task.ID, map[string]string{
		"differ.txt": "SRC1\n",
		"new.txt":    "brand new\n",
	})
}

// TestMinAgeDays min_age_days 只拷贝 mtime 早于 N 天的文件（rclone --min-age 按
// mtime 过滤，与访问时间无关）。
func (s *E2ETestSuite) TestMinAgeDays() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "minage-src")
	dstDir := filepath.Join(s.mountA2, "minage-dst")
	s.writeTree(srcDir, map[string]string{
		"old.txt":   "old content\n",
		"fresh.txt": "fresh content\n",
	})
	s.setMtime(filepath.Join(srcDir, "old.txt"), time.Now(), 3*24*time.Hour)
	// fresh.txt 保持当前 mtime，不应被拷贝。

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-min-age",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		MinAgeDays:    1,
	})
	s.Require().NoError(err, "create min-age task")
	s.Assert().Equal(1, task.MinAgeDays)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete")

	// 根散文件仍会被扫描标记成 known_files（确认是普通文件），但 --min-age 不能
	// 通过 --files-from-raw 表达，Agent 必须保留内联路径而不能 spill。
	var pathShards int
	for _, shard := range s.listShardsDB(task.ID) {
		if len(shard.Paths) == 0 {
			continue
		}
		pathShards++
		s.Assert().True(shard.KnownFiles,
			"root-file shard %s must be marked known_files (paths=%v)", shard.ID, shard.Paths)
	}
	s.Require().Positive(pathShards, "flat root must produce a root-file shard")
	s.Assert().False(s.taskAgentLogsContain(task.ID, "files-from spill"),
		"min_age must keep inline paths: files-from-raw cannot carry --min-age")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertCopied(task.ID, dstDir, map[string]string{"old.txt": "old content\n"})
}
