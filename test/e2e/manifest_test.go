package e2e

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// 指定清单（file_list / dir_list）用例：源端放一棵比清单更大的目录树，断言
// 只有清单内的条目被搬到目标端、清单外的条目一个都不出现。

// manifestSourceTree 是清单用例共用的源端目录树：根散文件 + 三个一级目录，
// 其中 d2 下还有子目录，便于构造"只选子目录"的 dir_list。
func manifestSourceTree() map[string]string {
	return map[string]string{
		"root.txt":        "root file\n",
		"a.txt":           "file a\n",
		"b.txt":           "file b\n",
		"d1/x.txt":        "d1 x\n",
		"d1/deep/y.txt":   "d1 deep y\n",
		"d2/z.txt":        "d2 z\n",
		"d2/sub/w.txt":    "d2 sub w\n",
		"d2/sub/deep.txt": "d2 sub deep\n",
		"d3/v.txt":        "d3 v\n",
	}
}

// pick 从文件树里挑出指定相对路径，构造期望落地的子集。
func pick(tree map[string]string, rels ...string) map[string]string {
	out := make(map[string]string, len(rels))
	for _, rel := range rels {
		content, ok := tree[rel]
		if !ok {
			panic("pick: unknown path " + rel)
		}
		out[rel] = content
	}
	return out
}

// assertAbsent 断言 dir 下这些相对路径都不存在（清单外的条目不应被搬运）。
func (s *E2ETestSuite) assertAbsent(dir string, rels ...string) {
	for _, rel := range rels {
		_, err := os.Stat(filepath.Join(dir, rel))
		s.Assert().True(os.IsNotExist(err), "%s should not be copied (outside manifest), stat err=%v", rel, err)
	}
}

// waitCompleted 等任务到 completed；失败时把任务的 status/last_error 带进报错信息。
func (s *E2ETestSuite) waitCompleted(taskID string, timeout time.Duration) *model.Task {
	ctx := context.Background()
	err := s.serverClient.WaitForTaskStatus(ctx, taskID, model.TaskStatusCompleted, timeout)
	task, getErr := s.serverClient.GetTask(ctx, taskID)
	s.Require().NoError(getErr, "get task %s", taskID)
	s.Require().NoError(err, "task should complete (status=%s last_error=%q)", task.Status, task.LastError)
	return task
}

// TestFileListInline 内联 file_list：只搬清单里的文件，清单外的同级/子目录文件不搬。
func (s *E2ETestSuite) TestFileListInline() {
	ctx := context.Background()

	tree := manifestSourceTree()
	srcDir := filepath.Join(s.mountA1, "filelist-src")
	dstDir := filepath.Join(s.mountA2, "filelist-dst")
	s.writeTree(srcDir, tree)

	// 内联粘贴同时接受文件与目录条目：d2 是目录，必须递归复制整棵子树。
	listed := []string{"a.txt", "d1/deep/y.txt", "d2"}
	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-filelist-inline",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    "file_list",
		FilterPaths:   listed,
	})
	s.Require().NoError(err, "create file_list task")
	s.Assert().Equal(model.FilterFileList, task.FilterType)

	s.waitCompleted(task.ID, 2*time.Minute)

	// 内联粘贴的 file_list 仍走 IncludeRule（允许目录条目递归）；只有上传清单
	// 才标 known_files 并改走 files-from。
	shards := s.listShardsDB(task.ID)
	s.Require().NotEmpty(shards, "file_list task must produce shards")
	for _, shard := range shards {
		s.Assert().False(shard.KnownFiles,
			"file_list shard %s must not be marked known_files (paths=%v)", shard.ID, shard.Paths)
	}
	s.Assert().False(s.taskAgentLogsContain(task.ID, "files-from spill"),
		"inline paste must keep IncludeRule so directory entries still recurse")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertCopied(task.ID, dstDir,
		pick(tree, "a.txt", "d1/deep/y.txt", "d2/z.txt", "d2/sub/w.txt", "d2/sub/deep.txt"))
	s.assertAbsent(dstDir, "root.txt", "b.txt", "d1/x.txt", "d3")
}

// TestFileListAbsoluteAndDuplicatePaths 内联 file_list 混用绝对路径（源目录下）、
// 相对路径、重复条目和空白行：server 归一化为相对路径并去重，结果只搬一份。
func (s *E2ETestSuite) TestFileListAbsoluteAndDuplicatePaths() {
	ctx := context.Background()

	tree := manifestSourceTree()
	srcDir := filepath.Join(s.mountA1, "filelist-abs-src")
	dstDir := filepath.Join(s.mountA2, "filelist-abs-dst")
	s.writeTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-filelist-abs",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    "file_list",
		FilterPaths: []string{
			filepath.Join(srcDir, "b.txt"), // 绝对路径
			"b.txt",                        // 与上一行是同一文件
			"  d2/z.txt  ",                 // 前后空白
			"",                             // 空行
			filepath.Join(srcDir, "d3/v.txt"),
		},
	})
	s.Require().NoError(err, "create file_list task with absolute paths")
	s.Assert().Equal(model.FilterFileList, task.FilterType)

	// server 存下的清单：绝对路径已相对化、空白已去掉、重复已合并、空行已丢弃，
	// 保持首次出现顺序。
	stored, err := s.serverClient.GetFilterPaths(ctx, task.ID)
	s.Require().NoError(err, "get normalized filter paths")
	s.Assert().Equal([]string{"b.txt", "d2/z.txt", "d3/v.txt"}, stored, "normalized filter_paths")

	done := s.waitCompleted(task.ID, 2*time.Minute)

	s.Assert().Equal(1, done.ShardsTotal, "3 files under default files_per_shard should yield 1 shard")
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertCopied(task.ID, dstDir, pick(tree, "b.txt", "d2/z.txt", "d3/v.txt"))
	s.assertAbsent(dstDir, "root.txt", "a.txt", "d1", "d2/sub")
}

// TestFileListRejectsPathOutsideSource 清单里出现源目录之外的绝对路径时，创建直接 400。
func (s *E2ETestSuite) TestFileListRejectsPathOutsideSource() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "filelist-outside-src")
	s.writeTree(srcDir, map[string]string{"a.txt": "a\n"})

	status, body := s.serverClient.CreateTaskExpectError(ctx, clients.CreateTaskRequest{
		Name:          "e2e-filelist-outside",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + filepath.Join(s.mountA2, "filelist-outside-dst"),
		FilterType:    "file_list",
		FilterPaths:   []string{"a.txt", filepath.Join(s.mountA1, "other-dir", "x.txt")},
	})
	s.Assert().Equal(http.StatusBadRequest, status, "path outside source should be rejected, body=%s", body)
	s.Assert().Contains(body, "not under the source directory", "body=%s", body)
}

// TestFileListFilesPerShard files_per_shard 控制切片：5 个文件、每片 2 个 → 3 个分片，
// 所有分片都成功且文件全部落地。
func (s *E2ETestSuite) TestFileListFilesPerShard() {
	ctx := context.Background()

	tree := manifestSourceTree()
	srcDir := filepath.Join(s.mountA1, "filelist-shard-src")
	dstDir := filepath.Join(s.mountA2, "filelist-shard-dst")
	s.writeTree(srcDir, tree)

	listed := []string{"a.txt", "b.txt", "root.txt", "d1/x.txt", "d3/v.txt"}
	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-filelist-shards",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    "file_list",
		FilterPaths:   listed,
		FilesPerShard: 2,
	})
	s.Require().NoError(err, "create file_list task with files_per_shard")
	s.Assert().Equal(model.FilterFileList, task.FilterType)

	done := s.waitCompleted(task.ID, 2*time.Minute)

	s.Assert().Equal(3, done.ShardsTotal, "5 files / 2 per shard should yield 3 shards")
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertCopied(task.ID, dstDir, pick(tree, listed...))
	s.assertAbsent(dstDir, "d1/deep", "d2")
}

// TestFileListMissingEntry 清单里有源端不存在的文件：任务仍完成，存在的文件照常搬运，
// 不存在的条目不会在目标端凭空出现。
func (s *E2ETestSuite) TestFileListMissingEntry() {
	ctx := context.Background()

	tree := manifestSourceTree()
	srcDir := filepath.Join(s.mountA1, "filelist-missing-src")
	dstDir := filepath.Join(s.mountA2, "filelist-missing-dst")
	s.writeTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-filelist-missing",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    "file_list",
		FilterPaths:   []string{"a.txt", "not-exist.txt", "d1/nope/ghost.txt"},
	})
	s.Require().NoError(err, "create file_list task with missing entries")
	s.Assert().Equal(model.FilterFileList, task.FilterType)

	done := s.waitCompleted(task.ID, 2*time.Minute)

	s.Assert().Equal(1, done.ShardsTotal, "3 entries under default files_per_shard should yield 1 shard")
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertCopied(task.ID, dstDir, pick(tree, "a.txt"))
	// 不存在的条目不会在目标端留下文件或空目录。
	s.assertAbsent(dstDir, "not-exist.txt", "d1", "root.txt", "b.txt", "d2", "d3")
}

// TestFileListCrossRegion 跨 region 的 file_list：每个分片经 SFTP，且只搬清单内文件。
func (s *E2ETestSuite) TestFileListCrossRegion() {
	ctx := context.Background()

	tree := manifestSourceTree()
	srcDir := filepath.Join(s.mountA1, "filelist-xr-src") // region-a
	dstDir := filepath.Join(s.mountB, "filelist-xr-dst")  // region-b
	s.writeTree(srcDir, tree)

	listed := []string{"b.txt", "d2/sub/deep.txt", "d3/v.txt"}
	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-filelist-xr",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteB + ":" + dstDir,
		FilterType:    "file_list",
		FilterPaths:   listed,
		FilesPerShard: 2,
	})
	s.Require().NoError(err, "create cross-region file_list task")
	s.Assert().Equal(model.FilterFileList, task.FilterType)

	done := s.waitCompleted(task.ID, 3*time.Minute)

	s.Assert().Equal(2, done.ShardsTotal, "3 files / 2 per shard should yield 2 shards")
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsSFTP(task.ID)
	s.assertCopied(task.ID, dstDir, pick(tree, listed...))
	s.assertAbsent(dstDir, "root.txt", "a.txt", "d1", "d2/z.txt", "d2/sub/w.txt")
}

// TestDirListInline 内联 dir_list：只搬清单目录下的全部文件（递归），
// 未列出的一级目录、根散文件、同级文件都不搬；可只选子目录（d2/sub）。
func (s *E2ETestSuite) TestDirListInline() {
	ctx := context.Background()

	tree := manifestSourceTree()
	srcDir := filepath.Join(s.mountA1, "dirlist-src")
	dstDir := filepath.Join(s.mountA2, "dirlist-dst")
	s.writeTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-dirlist-inline",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    "dir_list",
		FilterPaths:   []string{"d1", "d2/sub"},
	})
	s.Require().NoError(err, "create dir_list task")
	s.Assert().Equal(model.FilterDirList, task.FilterType)

	done := s.waitCompleted(task.ID, 2*time.Minute)

	// 目录数远小于单次扫描上限，默认每个目录一个分片。
	s.Assert().Equal(2, done.ShardsTotal, "2 dirs should yield 2 shards")
	// 目录分片必须递归，不能被标成 known_files（那会让 Agent 只匹配目录本身）。
	for _, shard := range s.listShardsDB(task.ID) {
		s.Assert().False(shard.KnownFiles,
			"dir_list shard %s must keep the recursive IncludeRule representation (dirs=%v)", shard.ID, shard.Dirs)
	}
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertCopied(task.ID, dstDir, pick(tree, "d1/x.txt", "d1/deep/y.txt", "d2/sub/w.txt", "d2/sub/deep.txt"))
	s.assertAbsent(dstDir, "root.txt", "a.txt", "d2/z.txt", "d3")
}

// TestDirListDirsPerShard dirs_per_shard 控制目录合并：3 个目录、每片 2 个 → 2 个分片。
func (s *E2ETestSuite) TestDirListDirsPerShard() {
	ctx := context.Background()

	tree := manifestSourceTree()
	srcDir := filepath.Join(s.mountA1, "dirlist-shard-src")
	dstDir := filepath.Join(s.mountA2, "dirlist-shard-dst")
	s.writeTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-dirlist-shards",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    "dir_list",
		FilterPaths:   []string{"d1", "d2", "d3"},
		DirsPerShard:  2,
	})
	s.Require().NoError(err, "create dir_list task with dirs_per_shard")
	s.Assert().Equal(model.FilterDirList, task.FilterType)

	done := s.waitCompleted(task.ID, 2*time.Minute)

	s.Assert().Equal(2, done.ShardsTotal, "3 dirs / 2 per shard should yield 2 shards")
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertCopied(task.ID, dstDir, pick(tree,
		"d1/x.txt", "d1/deep/y.txt", "d2/z.txt", "d2/sub/w.txt", "d2/sub/deep.txt", "d3/v.txt"))
	s.assertAbsent(dstDir, "root.txt", "a.txt", "b.txt")
}

// TestDirListCrossRegion 跨 region 的 dir_list：每个分片经 SFTP，只搬清单目录。
func (s *E2ETestSuite) TestDirListCrossRegion() {
	ctx := context.Background()

	tree := manifestSourceTree()
	srcDir := filepath.Join(s.mountA1, "dirlist-xr-src") // region-a
	dstDir := filepath.Join(s.mountB, "dirlist-xr-dst")  // region-b
	s.writeTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-dirlist-xr",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteB + ":" + dstDir,
		FilterType:    "dir_list",
		FilterPaths:   []string{"d1", "d3"},
	})
	s.Require().NoError(err, "create cross-region dir_list task")
	s.Assert().Equal(model.FilterDirList, task.FilterType)

	done := s.waitCompleted(task.ID, 3*time.Minute)

	s.Assert().Equal(2, done.ShardsTotal, "2 dirs should yield 2 shards")
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsSFTP(task.ID)
	s.assertCopied(task.ID, dstDir, pick(tree, "d1/x.txt", "d1/deep/y.txt", "d3/v.txt"))
	s.assertAbsent(dstDir, "root.txt", "a.txt", "b.txt", "d2")
}

// TestManifestUploadFileList manifest_mode + 上传本地 file_list 清单：
// 创建后停在 importing；上传后 202，导入完成后自动执行；注释/空行忽略，
// 源目录外的绝对路径被跳过不计入；ManifestLines 为有效行数。上传的 file_list
// 分片带 known_files，Agent 以 --files-from-raw 复制；目录条目被忽略并告警。
func (s *E2ETestSuite) TestManifestUploadFileList() {
	ctx := context.Background()

	tree := manifestSourceTree()
	srcDir := filepath.Join(s.mountA1, "manifest-fl-src")
	dstDir := filepath.Join(s.mountA2, "manifest-fl-dst")
	s.writeTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-manifest-filelist",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    "file_list",
		ManifestMode:  true,
		FilesPerShard: 2,
	})
	s.Require().NoError(err, "create manifest_mode file_list task")
	s.Assert().Equal(model.TaskStatusImporting, task.Status, "manifest task waits for upload in importing")
	s.Assert().True(task.ManifestMode)

	manifest := strings.Join([]string{
		"# 注释行会被忽略",
		"a.txt",
		"",
		filepath.Join(srcDir, "d1/deep/y.txt"), // 源目录下的绝对路径
		filepath.Join(s.mountA1, "elsewhere/skip.txt"), // 源目录外：跳过
		"d2/sub/w.txt",
		"d1/", // 目录条目：上传的 file_list 按文件处理，这一行不会复制
	}, "\n") + "\n"
	status, body := s.serverClient.UploadPathsFile(ctx, task.ID, "file_list", "list.txt", []byte(manifest))
	s.Require().Equal(http.StatusAccepted, status, "upload manifest, body=%s", body)

	done := s.waitCompleted(task.ID, 2*time.Minute)

	s.Assert().Equal(model.FilterFileList, done.FilterType)
	s.Assert().Equal(3, done.ManifestLines, "3 file lines (comment/blank/outside-root/directory-entry skipped)")
	s.Assert().Equal("list.txt", done.ManifestFileName)
	s.Assert().Equal(2, done.ShardsTotal, "3 lines / 2 per shard should yield 2 shards")
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)

	// 上传的 file_list 由 Agent 切成 part，分片只引用 part 路径，不再内联 paths。
	for _, shard := range s.listShardsDB(task.ID) {
		s.Assert().NotEmpty(shard.ManifestPath, "shard %s must reference its part file", shard.ID)
		s.Assert().Empty(shard.Paths, "shard %s must not carry inline paths", shard.ID)
	}
	s.Require().True(s.waitAgentLogsContainTask(task.ID, "manifest split fetch start", 5*time.Second),
		"the Agent must fetch the uploaded manifest from the Server")
	entry, ok := s.agentLogEntryTask(task.ID, "manifest split scan complete")
	s.Require().True(ok, "the split must log its scan summary")
	s.Assert().Equal(float64(1), entry.numberField("dir_entry_ignored"),
		"exactly the trailing-slash entry must be ignored")
	s.assertUploadSplitOnAgent(task.ID, s.workerA, s.manifestDirA, []string{"a.txt", "d1/deep/y.txt", "d2/sub/w.txt"})

	s.assertCopied(task.ID, dstDir, pick(tree, "a.txt", "d1/deep/y.txt", "d2/sub/w.txt"))
	s.assertAbsent(dstDir, "root.txt", "b.txt", "d1/x.txt", "d2/z.txt", "d2/sub/deep.txt", "d3", "elsewhere")
}

// TestManifestUploadDirList manifest_mode + 上传本地 dir_list 清单：只搬清单目录。
func (s *E2ETestSuite) TestManifestUploadDirList() {
	ctx := context.Background()

	tree := manifestSourceTree()
	srcDir := filepath.Join(s.mountA1, "manifest-dl-src")
	dstDir := filepath.Join(s.mountA2, "manifest-dl-dst")
	s.writeTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-manifest-dirlist",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    "dir_list",
		ManifestMode:  true,
	})
	s.Require().NoError(err, "create manifest_mode dir_list task")
	s.Assert().Equal(model.TaskStatusImporting, task.Status, "manifest task waits for upload in importing")
	s.Assert().True(task.ManifestMode)

	manifest := "d2/sub\n" + filepath.Join(srcDir, "d3") + "\n"
	status, body := s.serverClient.UploadPathsFile(ctx, task.ID, "dir_list", "dirs.txt", []byte(manifest))
	s.Require().Equal(http.StatusAccepted, status, "upload manifest, body=%s", body)

	done := s.waitCompleted(task.ID, 2*time.Minute)

	s.Assert().Equal(model.FilterDirList, done.FilterType)
	s.Assert().Equal(2, done.ManifestLines)
	s.Assert().Equal("dirs.txt", done.ManifestFileName)
	// manifest dir_list 默认每片 1000 个目录，2 个目录合成 1 个分片。
	s.Assert().Equal(1, done.ShardsTotal, "2 dirs under default dirs_per_shard should yield 1 shard")
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	// dir_list 也由 Agent 切成 part，分片引用 part 路径、不内联 Dirs；
	// 复制端对目录清单走 readManifestAsDirs 的递归语义。
	for _, shard := range s.listShardsDB(task.ID) {
		s.Assert().NotEmpty(shard.ManifestPath, "dir_list shard %s must reference its part file", shard.ID)
		s.Assert().Empty(shard.Dirs, "dir_list shard %s must not carry inline directories", shard.ID)
		s.Assert().False(shard.KnownFiles,
			"dir_list shard %s must stay on the recursive representation", shard.ID)
	}
	s.Assert().False(s.taskAgentLogsContain(task.ID, "files-from spill"),
		"dir_list must not spill to files-from; directory prefixes need recursion")
	s.assertUploadSplitOnAgent(task.ID, s.workerA, s.manifestDirA, []string{"d2/sub", filepath.Join(srcDir, "d3")})
	s.assertCopied(task.ID, dstDir, pick(tree, "d2/sub/w.txt", "d2/sub/deep.txt", "d3/v.txt"))
	s.assertAbsent(dstDir, "root.txt", "a.txt", "b.txt", "d1", "d2/z.txt")
}

// TestManifestUploadCrossRegion manifest_mode 上传清单 + 跨 region：经 SFTP 只搬清单文件。
func (s *E2ETestSuite) TestManifestUploadCrossRegion() {
	ctx := context.Background()

	tree := manifestSourceTree()
	srcDir := filepath.Join(s.mountA1, "manifest-xr-src") // region-a
	dstDir := filepath.Join(s.mountB, "manifest-xr-dst")  // region-b
	s.writeTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-manifest-xr",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteB + ":" + dstDir,
		FilterType:    "file_list",
		ManifestMode:  true,
	})
	s.Require().NoError(err, "create cross-region manifest task")
	s.Assert().Equal(model.TaskStatusImporting, task.Status, "manifest task waits for upload in importing")

	status, body := s.serverClient.UploadPathsFile(ctx, task.ID, "file_list", "xr.txt",
		[]byte("root.txt\nd1/x.txt\n"))
	s.Require().Equal(http.StatusAccepted, status, "upload manifest, body=%s", body)

	done := s.waitCompleted(task.ID, 3*time.Minute)

	s.Assert().Equal(model.FilterFileList, done.FilterType)
	s.Assert().Equal(2, done.ManifestLines)
	s.Assert().Equal("xr.txt", done.ManifestFileName)
	s.Assert().Equal(1, done.ShardsTotal, "2 files under default files_per_shard should yield 1 shard")
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsSFTP(task.ID)
	s.assertUploadSplitOnAgent(task.ID, s.workerA, s.manifestDirA, []string{"root.txt", "d1/x.txt"})
	s.assertCopied(task.ID, dstDir, pick(tree, "root.txt", "d1/x.txt"))
	s.assertAbsent(dstDir, "a.txt", "b.txt", "d1/deep", "d2", "d3")
}

// TestManifestValidation 清单相关的参数校验：
//   - manifest_mode 不能同时带 filter_paths（400）
//   - manifest_mode 必须配合 file_list/dir_list（filter_type=all → 400）
//   - 非 manifest_mode 任务不能上传清单（409）
//   - 清单全是注释/空行 → 导入后任务 failed（manifest is empty）
func (s *E2ETestSuite) TestManifestValidation() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "manifest-validate-src")
	dstDir := filepath.Join(s.mountA2, "manifest-validate-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "a\n"})
	base := clients.CreateTaskRequest{
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
	}

	// 1. manifest_mode + filter_paths → 400
	req := base
	req.Name, req.FilterType, req.ManifestMode, req.FilterPaths = "e2e-mv-paths", "file_list", true, []string{"a.txt"}
	status, body := s.serverClient.CreateTaskExpectError(ctx, req)
	s.Assert().Equal(http.StatusBadRequest, status, "body=%s", body)
	s.Assert().Contains(body, "manifest_mode cannot include filter_paths", "body=%s", body)

	// 2. manifest_mode + filter_type=all → 400
	req = base
	req.Name, req.ManifestMode = "e2e-mv-all", true
	status, body = s.serverClient.CreateTaskExpectError(ctx, req)
	s.Assert().Equal(http.StatusBadRequest, status, "body=%s", body)
	s.Assert().Contains(body, "manifest_mode requires", "body=%s", body)

	// 3. 非 manifest_mode 的 file_list 任务上传清单 → 409
	req = base
	req.Name, req.FilterType, req.FilterPaths = "e2e-mv-inline", "file_list", []string{"a.txt"}
	inline, err := s.serverClient.CreateTask(ctx, req)
	s.Require().NoError(err, "create inline file_list task")
	status, body = s.serverClient.UploadPathsFile(ctx, inline.ID, "file_list", "list.txt", []byte("a.txt\n"))
	s.Assert().Equal(http.StatusConflict, status, "upload to non-manifest task, body=%s", body)
	s.waitCompleted(inline.ID, 2*time.Minute)
	s.assertShardsConsistent(inline.ID)
	s.assertAllShardsLocal(inline.ID)
	s.assertCopied(inline.ID, dstDir, map[string]string{"a.txt": "a\n"})

	// 4. 清单没有有效行 → 任务 failed
	req = base
	req.Name, req.FilterType, req.ManifestMode = "e2e-mv-empty", "file_list", true
	empty, err := s.serverClient.CreateTask(ctx, req)
	s.Require().NoError(err, "create manifest task for empty upload")
	status, body = s.serverClient.UploadPathsFile(ctx, empty.ID, "file_list", "empty.txt", []byte("# only comment\n\n"))
	s.Require().Equal(http.StatusAccepted, status, "upload empty manifest, body=%s", body)
	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, empty.ID, model.TaskStatusFailed, 1*time.Minute),
		"empty manifest should fail the task")
	failed, err := s.serverClient.GetTask(ctx, empty.ID)
	s.Require().NoError(err)
	s.Assert().Contains(failed.LastError, "is empty")
}

// agentLogsContainTask matches a structured Agent log message together with
// the task_id field. The split is a worker-scope command, so it has no
// attempt_id and taskAgentLogsContain (which filters by attempt) cannot see it.
func (s *E2ETestSuite) agentLogsContainTask(taskID, sub string) bool {
	for _, handle := range s.agentHandles {
		logs, err := handle.GetLogs()
		if err != nil {
			continue
		}
		for _, entry := range parseStructuredLogs(logs) {
			if strings.Contains(entry.message(), sub) && entry.stringField("task_id") == taskID {
				return true
			}
		}
	}
	return false
}

func (s *E2ETestSuite) agentLogEntryTask(taskID, message string) (structuredLogEntry, bool) {
	var found structuredLogEntry
	for _, handle := range s.agentHandles {
		logs, err := handle.GetLogs()
		if err != nil {
			continue
		}
		for _, entry := range parseStructuredLogs(logs) {
			if entry.message() == message && entry.stringField("task_id") == taskID {
				found = entry
			}
		}
	}
	return found, found != nil
}

func (s *E2ETestSuite) waitAgentLogsContainTask(taskID, sub string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if s.agentLogsContainTask(taskID, sub) {
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false
}

// assertUploadSplitOnAgent verifies the intended change end to end: the upload
// was split by the expected Agent into the region's configured manifest_dir,
// the task records that Agent as manifest producer, the transfer commands carry
// the part path instead of the manifest entries, and nothing new was written
// under the Agent's worker_dir.
func (s *E2ETestSuite) assertUploadSplitOnAgent(taskID, producer, manifestDir string, listed []string) {
	ctx := context.Background()
	task, err := s.serverClient.GetTask(ctx, taskID)
	s.Require().NoError(err, "get task %s", taskID)
	s.Assert().Equal(producer, task.ManifestProducerWorkerID, "upload must record its Split Worker as producer")

	prefix := strings.TrimRight(manifestDir, "/") + "/"
	shards := s.listShardsDB(taskID)
	s.Require().NotEmpty(shards, "uploaded manifest must produce shards")
	for _, shard := range shards {
		s.Assert().True(strings.HasPrefix(shard.ManifestPath, prefix),
			"shard %s manifest_path %q must be under region manifest_dir %q", shard.ID, shard.ManifestPath, manifestDir)
		s.Assert().Empty(shard.Paths, "shard %s must not inline paths", shard.ID)
		s.Assert().Empty(shard.Dirs, "shard %s must not inline directories", shard.ID)
	}

	payloads, err := s.dbClient.ListTransferPayloads(ctx, taskID)
	s.Require().NoError(err, "list transfer payloads for %s", taskID)
	s.Require().NotEmpty(payloads, "task must have dispatched transfer commands")
	for _, payload := range payloads {
		s.Assert().Contains(payload, `"manifest_path"`, "transfer command must point at the part file")
		for _, entry := range listed {
			s.Assert().NotContains(payload, entry, "transfer command must not inline manifest entry %q", entry)
		}
	}

	workerDirTask := filepath.Join(s.env.WorkDir(), "agents", producer, "sync-tasks", taskID)
	_, statErr := os.Stat(workerDirTask)
	s.Assert().True(os.IsNotExist(statErr),
		"with manifest_dir configured, %s must not be created under worker_dir (err=%v)", workerDirTask, statErr)
}
