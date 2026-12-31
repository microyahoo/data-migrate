package e2e

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// dir_list 扫描的两条边界：源端是单个文件时任务被改写成 file_list 直接拷贝；
// 源根条目多到 Agent 截断列举时，sync 任务改为由源端 Agent 递归列举成清单分片，
// landing/insight 仍退化为一个无过滤的整根分片。

// waitRescanFinished 等待重扫结束。重扫接口是异步的：ScanTask 返回时新一轮可能
// 已经开始甚至跑完，所以不能等某个中间状态，而是轮询到任务重新进入终态，并且
// manifest 版本确实换成了新一轮。
//
// 沿用上一轮的 manifest 版本说明这次"重扫"实际走的是清单模式的重置分支（不重新
// 列举源端），直接判失败。
func (s *E2ETestSuite) waitRescanFinished(ctx context.Context, taskID, previousVersion string, timeout time.Duration) *model.Task {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	var last *model.Task
	for time.Now().Before(deadline) {
		<-ticker.C
		task, err := s.serverClient.GetTask(ctx, taskID)
		if err != nil {
			continue
		}
		last = task
		switch task.Status {
		case model.TaskStatusFailed, model.TaskStatusCanceled:
			s.Require().Fail("rescan failed", "task %s ended %s: %s", taskID, task.Status, task.LastError)
		case model.TaskStatusCompleted:
			if task.ManifestVersion != previousVersion && task.ManifestVersion != "" {
				return task
			}
		}
	}
	s.Require().Fail("rescan did not list again",
		"task %s after %s: manifest version %q (was %q), status %s; the rescan reset the old shard plan instead of listing the source again",
		taskID, timeout, lastVersion(last), previousVersion, lastStatus(last))
	return last
}

func lastVersion(task *model.Task) string {
	if task == nil {
		return ""
	}
	return task.ManifestVersion
}

func lastStatus(task *model.Task) model.TaskStatus {
	if task == nil {
		return ""
	}
	return task.Status
}

// TestDirListSingleFileSource 源端 fs 指向单个文件而非目录：扫描应把任务改写为
// file_list 单分片，并把该文件拷到目标端，而不是以 "is a file not a directory" 失败。
func (s *E2ETestSuite) TestDirListSingleFileSource() {
	ctx := context.Background()

	srcFile := filepath.Join(s.mountA1, "scan-singlefile-src.jsonl")
	dstDir := filepath.Join(s.mountA2, "scan-singlefile-dst")
	s.Require().NoError(os.WriteFile(srcFile, []byte("one line\n"), 0644))

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-dirlist-single-file",
		SourceFS:      remoteA + ":" + srcFile,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterDirList),
	})
	s.Require().NoError(err, "create single-file dir_list task")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.Assert().Equal(model.FilterFileList, final.FilterType, "single-file source should be rewritten to file_list")
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.Assert().Equal(1, final.ShardsTotal, "one shard for the single file")
	s.assertCopied(task.ID, dstDir, map[string]string{filepath.Base(srcFile): "one line\n"})
}

// TestSingleFileDestinationFileNameStripped 调用方（例如导入方/API）把目标写成
// ".../<源文件名>" 时，扫描应把 destination_fs 收窄到父目录，让文件正好落在用户
// 写的那个路径上。否则 rclone 会把目标文件路径当目录根：路径不存在时创建
// "<name>/<name>" 嵌套目录，路径已存在为文件时报 "is a file not a directory"。
func (s *E2ETestSuite) TestSingleFileDestinationFileNameStripped() {
	ctx := context.Background()

	srcFile := filepath.Join(s.mountA1, "dest-strip-src.jsonl")
	dstDir := filepath.Join(s.mountA2, "dest-strip-dst")
	dstWithName := filepath.Join(dstDir, filepath.Base(srcFile))
	s.Require().NoError(os.WriteFile(srcFile, []byte("destination strip\n"), 0644))

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-single-file-destination-strip",
		SourceFS:      remoteA + ":" + srcFile,
		DestinationFS: remoteA + ":" + dstWithName,
		// 与前端一致：已知源是文件时 filter_type 落 all。
	})
	s.Require().NoError(err, "create task with a file-named destination")
	s.Assert().Equal(remoteA+":"+dstWithName, task.DestinationFS,
		"create keeps the user-provided destination until the scan classifies the source")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.Assert().Equal(model.FilterFileList, final.FilterType,
		"single-file source should be rewritten to file_list")
	s.Assert().Equal(remoteA+":"+dstDir, final.DestinationFS,
		"scan must fold a destination that names the source file to its parent directory")
	s.assertShardsConsistent(task.ID)
	s.assertSingleFilePlan(task.ID, remoteA+":"+srcFile)
	s.assertCopied(task.ID, dstDir, map[string]string{filepath.Base(srcFile): "destination strip\n"})
}

// TestDirListTruncatedListingProducesManifestShards 源根条目超过 Agent 的列举上限时，
// sync 任务不再退化成单个整根分片，而是由源端 Agent 递归列举并落成 part 文件，
// 每个 part 一个分片，可分发到多台工作节点并行执行。
// 上限由套件压到 e2eMaxTopLevelEntries，files_per_shard 压到 5，让一个小目录就能
// 产出多个清单分片。
//
// 两个入口都要覆盖：生产上出问题的是"不限"（不填 filter_type，落到 FilterAll，
// doScan 的 default 分支），而 dir_list 是显式分支。两者最终都进 doScanDirList 的
// 截断分支，但 ListFirstType 不同，UI 靠它还原用户原本的选择。
func (s *E2ETestSuite) TestDirListTruncatedListingProducesManifestShards() {
	for _, tc := range []struct {
		name          string
		filterType    string // 空 = 不限（FilterAll），即生产截图里的配置
		wantFirstType model.FilterType
	}{
		{name: "all_files", filterType: "", wantFirstType: model.FilterAll},
		{name: "dir_list", filterType: string(model.FilterDirList), wantFirstType: model.FilterDirList},
	} {
		s.Run(tc.name, func() {
			s.assertTruncatedSyncProducesManifestShards(tc.name, tc.filterType, tc.wantFirstType)
		})
	}
}

func (s *E2ETestSuite) assertTruncatedSyncProducesManifestShards(name, filterType string, wantFirstType model.FilterType) {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "scan-manifest-src-"+name)
	dstDir := filepath.Join(s.mountA2, "scan-manifest-dst-"+name)
	// 一级条目数必须超过 e2eMaxTopLevelEntries 才会触发截断分支。
	files := map[string]string{
		"sub/b.txt":   "nested file\n",
		"sub/c.txt":   "another nested\n",
		"other/d.txt": "sibling dir\n",
	}
	total := 3
	for i := 0; i < e2eMaxTopLevelEntries; i++ {
		files[fmt.Sprintf("root-%03d.txt", i)] = fmt.Sprintf("root file %d\n", i)
		total++
	}
	s.writeTree(srcDir, files)

	const filesPerShard = 5
	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-truncated-manifest-" + name,
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    filterType,
		FilesPerShard: filesPerShard,
	})
	s.Require().NoError(err, "create truncated task %s", name)

	final := s.waitCompleted(task.ID, 3*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)

	wantShards := (total + filesPerShard - 1) / filesPerShard
	s.Assert().Equal(wantShards, final.ShardsTotal,
		"manifest listing must produce one shard per %d files", filesPerShard)
	s.Assert().Greater(final.ShardsTotal, 1, "the whole point: more than one shard")

	s.Assert().True(final.ManifestMode, "task must be manifest-backed")
	s.Assert().Equal("scan", final.ManifestSource, "manifest is generated by the scan, not uploaded")
	s.Assert().Equal(model.FilterFileList, final.FilterType, "manifest shards carry file paths")
	s.Assert().Equal(wantFirstType, final.ListFirstType, "the user's original selection is preserved")

	shards := s.listShardsDB(task.ID)
	s.Require().Len(shards, wantShards)
	prefix := strings.TrimRight(s.manifestDirA, "/") + "/"
	for _, shard := range shards {
		s.Assert().NotEmpty(shard.ManifestPath, "every shard must carry a manifest path")
		s.Assert().True(strings.HasPrefix(shard.ManifestPath, prefix),
			"scan manifest shard %s path %q must be under the region manifest_dir %q", shard.ID, shard.ManifestPath, s.manifestDirA)
		s.Assert().Empty(shard.Dirs, "manifest shards carry no directory filter")
	}
	s.Assert().Equal(s.workerA, final.ManifestProducerWorkerID, "scan split must record its producer")
	s.assertCopied(task.ID, dstDir, files)
}

// TestDirListTruncatedRescanRebuildsManifest 截断任务重扫时重新列举源端、重建清单：
// 换一个新的 manifest 版本、分片指向新一轮的 part 文件，第一轮之后新增的文件进入
// 新清单并被拷贝，数据完整。
func (s *E2ETestSuite) TestDirListTruncatedRescanRebuildsManifest() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "scan-manifest-rescan-src")
	dstDir := filepath.Join(s.mountA2, "scan-manifest-rescan-dst")
	files := map[string]string{}
	for i := 0; i < e2eMaxTopLevelEntries+5; i++ {
		files[fmt.Sprintf("f-%03d.txt", i)] = fmt.Sprintf("content %d\n", i)
	}
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-dirlist-rescan-manifest",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterDirList),
		FilesPerShard: 5,
	})
	s.Require().NoError(err, "create dir_list task")

	first := s.waitCompleted(task.ID, 3*time.Minute)
	s.Require().True(first.ManifestMode, "first run must be manifest-backed")
	s.Require().NotEmpty(first.ManifestVersion)
	firstShards := s.listShardsDB(task.ID)
	s.Require().NotEmpty(firstShards)

	// 第一轮之后新增的文件：只有重新列举才会进入第二轮的分片清单。
	const added = "f-added-after-first-run.txt"
	s.Require().NoError(os.WriteFile(filepath.Join(srcDir, added), []byte("added later\n"), 0o644))
	files[added] = "added later\n"

	// 重扫是异步的。轮询到任务重新进入终态并且 manifest 版本已换代：扫描生成的
	// 清单每轮都要重新列举源端，沿用旧版本就说明走的是重置分支。
	s.Require().NoError(s.serverClient.ScanTask(ctx, task.ID), "rescan")
	second := s.waitRescanFinished(ctx, task.ID, first.ManifestVersion, 3*time.Minute)

	s.Assert().True(second.ManifestMode, "rescan must stay manifest-backed")
	s.Assert().Equal(model.FilterFileList, second.FilterType, "manifest shards carry file paths")
	s.Assert().Equal(model.FilterDirList, second.ListFirstType, "the user's original selection is preserved")
	s.Assert().NotEmpty(second.ManifestVersion, "rescan must still be manifest-backed")
	s.Assert().NotEqual(first.ManifestVersion, second.ManifestVersion,
		"a rescan must list again under a new manifest version")

	// 分片集合必须重建：分片 ID 按 Index 生成（<task>-shard-%06d），两轮必然重名，
	// 所以不能靠 ID 判断。清单 part 文件落在 <manifests>/<version>/ 下，新一轮的
	// 分片必须全部指向新版本的目录；任何一个还指着上一轮的 part 就说明走的是
	// "重置旧分片"而不是重新列举。
	secondShards := s.listShardsDB(task.ID)
	s.Require().NotEmpty(secondShards)
	firstDir := filepath.Dir(firstShards[0].ManifestPath)
	secondDir := filepath.Dir(secondShards[0].ManifestPath)
	s.Assert().NotEqual(firstDir, secondDir, "rescan must write its parts under the new manifest version")
	var listed []string
	for _, shard := range secondShards {
		s.Assert().NotEmpty(shard.ManifestPath, "every shard must carry a manifest path")
		s.Assert().Equal(secondDir, filepath.Dir(shard.ManifestPath),
			"shard %s still points at the previous run's manifest part", shard.ID)
		body, err := os.ReadFile(shard.ManifestPath)
		s.Require().NoError(err, "read manifest of shard %s", shard.ID)
		listed = append(listed, strings.Split(strings.TrimSpace(string(body)), "\n")...)
	}
	s.Assert().Contains(listed, added, "the rescan must list the file added after the first run")
	s.assertCopied(task.ID, dstDir, files)
}

// TestDirListTruncatedManifestPreservesLinks 超大源根走清单分片时，links=true
// 的符号链接不能被静默丢掉。顶层列举用 WithLinks 才能看到链接；清单生产也必须
// 以同样方式列举，否则清单里没有 <name>.rclonelink，传输阶段不会还原链接，任务
// 仍会显示完成。
func (s *E2ETestSuite) TestDirListTruncatedManifestPreservesLinks() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "scan-manifest-links-src")
	dstDir := filepath.Join(s.mountA2, "scan-manifest-links-dst")
	tree := symlinkTree{
		files: map[string]string{"real.txt": "real content\n"},
		links: map[string]string{"link-to-real.txt": "real.txt"},
	}
	// 一级条目数超过 e2eMaxTopLevelEntries 才会走到截断/清单生产分支。
	for i := 0; i < e2eMaxTopLevelEntries; i++ {
		tree.files[fmt.Sprintf("root-%03d.txt", i)] = fmt.Sprintf("root file %d\n", i)
	}
	s.writeSymlinkTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-truncated-manifest-links",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterDirList),
		FilesPerShard: 5,
		Links:         true,
	})
	s.Require().NoError(err, "create truncated links task")

	final := s.waitCompleted(task.ID, 3*time.Minute)
	s.Require().True(final.ManifestMode, "task must be manifest-backed")
	s.Assert().Equal("scan", final.ManifestSource, "manifest is generated by the scan")
	s.assertShardsConsistent(task.ID)
	s.assertDestMatchesExceptLinks(dstDir, tree.files, tree.links)
	s.assertSymlinksRestored(dstDir, tree.links)
	s.assertTransferStats(task.ID, rclonelinkFiles(tree))
}

// TestListFirstFailedRescanRelistsSelection 回归：list-first 选择清单列举失败
// 后任务 failed 且 0 分片；修正清单后重扫不能再走 “重置 0 个分片并置 running”
// 的老路（会永远卡在扫描中），必须从原选择清单重新列举源端并完成拷贝。
func (s *E2ETestSuite) TestListFirstFailedRescanRelistsSelection() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "listfirst-rescan-src")
	dstDir := filepath.Join(s.mountA2, "listfirst-rescan-dst")
	s.writeTree(srcDir, map[string]string{
		"d1/a.txt": "a\n",
		"d1/b.txt": "b\n",
		"d2/c.txt": "c\n",
	})

	manifestPath := s.writeLocalManifestFile(s.mountA1, filepath.Join("listfirst-rescan", "dir.txt"), []byte("missing-dir\n"))
	manifestFS := remoteA + ":" + manifestPath

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-listfirst-failed-rescan",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterFileList),
		ManifestMode:  true,
		ListFirstCopy: true,
	})
	s.Require().NoError(err, "create list-first task")
	s.Require().Equal(model.TaskStatusImporting, task.Status, "manifest task should wait for upload")

	status, body := s.serverClient.UploadPathsFileFromRemote(ctx, task.ID, string(model.FilterDirList), manifestFS)
	s.Require().Equal(http.StatusAccepted, status, "upload selection manifest, body=%s", body)

	failed := s.waitTaskStatus(task.ID, 2*time.Minute, model.TaskStatusFailed)
	s.Require().Contains(failed.LastError, "source listing produced no files")
	s.Assert().Equal(model.ManifestStateFailed, failed.ManifestState)
	s.Assert().Empty(s.listShardsDB(task.ID), "failed source listing must leave no shards")
	s.Require().NotEmpty(failed.ManifestVersion, "failed attempt should record its manifest version")

	// 修正选择清单为真实目录后重扫：必须重新列举并产生分片。
	s.Require().NoError(os.WriteFile(manifestPath, []byte("d1\n"), 0o644))
	status, body = s.serverClient.ScanTaskExpectError(ctx, task.ID)
	s.Require().Equal(http.StatusOK, status, "rescan should be accepted, body=%s", body)
	s.Assert().Contains(body, "importing", "rescan must requeue the source listing before returning")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.Assert().True(final.ListFirstCopy, "rescan must stay list-first")
	s.Assert().NotEqual(failed.ManifestVersion, final.ManifestVersion,
		"rescan must list again under a new manifest version")
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertCopied(task.ID, dstDir, map[string]string{
		"d1/a.txt": "a\n",
		"d1/b.txt": "b\n",
	})
	s.assertAbsent(dstDir, "d2/c.txt")
}
