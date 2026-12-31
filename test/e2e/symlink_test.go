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

// 符号链接行为随 rclone 两端的后端类型而不同（rclone v1.74，links 映射到
// --links，见 internal/scheduler/scheduler.go）：
//
//   - links=false（默认）：符号链接被忽略（rclone 打 "Can't follow symlink
//     without -L/--copy-links"），不出现在目标端，也不计入任务汇报。
//   - links=true，两端都是同 region 的本地文件系统（direct_local）：符号链接被原样
//     还原成真正的符号链接，链接目标字符串保持不变，包括悬空链接和指向目录外的
//     绝对链接。
//
// links 只支持同 region 文件系统之间的同步（direct_local），跨 region 或非文件系统
// 任务在创建时直接被 API 拒绝。

// symlinkTree 描述一个含符号链接的源目录：files 是普通文件（相对路径→内容），
// links 是符号链接（相对路径→链接目标，可以是相对或绝对路径）。
type symlinkTree struct {
	files map[string]string
	links map[string]string
}

// writeSymlinkTree 在 dir 下落地 files 和 links。
func (s *E2ETestSuite) writeSymlinkTree(dir string, tree symlinkTree) {
	s.writeTree(dir, tree.files)
	for rel, target := range tree.links {
		p := filepath.Join(dir, rel)
		s.Require().NoError(os.MkdirAll(filepath.Dir(p), 0755))
		s.Require().NoError(os.Symlink(target, p))
	}
}

// sampleSymlinkTree 覆盖几种典型链接：指向同目录文件的相对链接、跨目录相对链接、
// 悬空链接（目标不存在）、以及指向目录外的绝对链接。
func sampleSymlinkTree(outside string) symlinkTree {
	return symlinkTree{
		files: map[string]string{
			"real.txt":     "real content\n",
			"sub/deep.txt": "deep content\n",
		},
		links: map[string]string{
			"link-to-real.txt": "real.txt",
			"sub/link-up.txt":  "../real.txt",
			"dangling.txt":     "does-not-exist",
			"abs-link.txt":     outside,
		},
	}
}

// rclonelinkFiles 返回 links 任务应计入汇报的条目：files 原样，每个符号链接按
// rclone 传输时的名字 "<name>.rclonelink" 计，字节数是链接目标字符串的长度。
func rclonelinkFiles(tree symlinkTree) map[string]string {
	out := map[string]string{}
	for rel, content := range tree.files {
		out[rel] = content
	}
	for rel, target := range tree.links {
		out[rel+".rclonelink"] = target
	}
	return out
}

// assertDestMatchesExceptLinks 同 assertDestMatches，但放行 links 中那些被还原成
// 真正符号链接的条目：diffTree 把符号链接一律报成非普通文件，而 links 模式下
// 它们正是期望结果，链接本身由 assertSymlinksRestored 校验。
func (s *E2ETestSuite) assertDestMatchesExceptLinks(dir string, files, links map[string]string) {
	diffs, err := diffTree(s.T(), dir, files)
	s.Require().NoError(err)
	var kept []string
	for _, d := range diffs {
		if rel, ok := strings.CutPrefix(d, "unexpected non-regular entry: "); ok {
			// scanTree 把符号链接追加成 "<rel> (<mode>)"。只剥掉末尾的模式后缀，
			// 不能按空格切割：含空格的链接名（如 "链接 文件"）会被截断而无法匹配。
			// 模式串本身不含 ')'，因此最后一个 " (" 才是分隔点。
			if idx := strings.LastIndex(rel, " ("); idx >= 0 {
				rel = rel[:idx]
			}
			if _, expected := links[rel]; expected {
				continue
			}
		}
		kept = append(kept, d)
	}
	s.Assert().Empty(kept, "destination %s does not match expected files:\n  %s", dir, strings.Join(kept, "\n  "))
}

// assertSymlinksRestored 校验 dir 下每个链接都被还原成真正的符号链接，且
// Readlink 得到的目标字符串与源端一致。
func (s *E2ETestSuite) assertSymlinksRestored(dir string, links map[string]string) {
	for rel, want := range links {
		p := filepath.Join(dir, rel)
		info, err := os.Lstat(p)
		s.Require().NoError(err, "symlink %s should exist", rel)
		s.Assert().NotEqual(0, info.Mode()&os.ModeSymlink, "%s should be a symlink, got %s", rel, info.Mode())
		got, err := os.Readlink(p)
		s.Require().NoError(err, "readlink %s", rel)
		s.Assert().Equal(want, got, "link target of %s", rel)
	}
}

// TestSymlinkSkippedByDefault 默认不拷贝符号链接：目标端只有普通文件，链接被
// 丢弃，任务汇报也只计普通文件。
func (s *E2ETestSuite) TestSymlinkSkippedByDefault() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-skip-src")
	dstDir := filepath.Join(s.mountA2, "symlink-skip-dst")
	tree := sampleSymlinkTree(filepath.Join(s.mountA1, "somewhere-else"))
	s.writeSymlinkTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-skip",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")
	s.Assert().False(task.Links)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	// 目标端只有普通文件；符号链接不落地。
	s.assertCopied(task.ID, dstDir, tree.files)
	for rel := range tree.links {
		_, err := os.Lstat(filepath.Join(dstDir, rel))
		s.Assert().True(os.IsNotExist(err), "symlink %s should be skipped", rel)
	}
}

// TestSymlinkLinks 同 region 本地直搬，links=true：符号链接在目标端被
// 还原成真正的符号链接，链接目标字符串保持不变。
func (s *E2ETestSuite) TestSymlinkLinks() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-src")
	dstDir := filepath.Join(s.mountA2, "symlink-dst")
	tree := sampleSymlinkTree(filepath.Join(s.mountA1, "somewhere-else"))
	s.writeSymlinkTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-copy",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		Links:         true,
	})
	s.Require().NoError(err, "create links task")
	s.Assert().True(task.Links)

	s.Require().NoError(
		s.serverClient.WaitForTaskStatus(ctx, task.ID, model.TaskStatusCompleted, 2*time.Minute),
		"task should complete")

	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	// 普通文件逐字节一致；符号链接被还原，目标字符串不变。
	s.assertDestMatchesExceptLinks(dstDir, tree.files, tree.links)
	s.assertSymlinksRestored(dstDir, tree.links)
	// 本地直搬时符号链接按链接目标字符串的字节数计入汇报。
	s.assertTransferStats(task.ID, rclonelinkFiles(tree))
}

// TestSymlinkLinksRootOnlySymlinks 源根目录只有符号链接时，顶级扫描仍应把它们
// 纳入分片。扫描时 WithLinks 让 local 后端以 "<name>.rclonelink" 列出链接；普通
// 列目录会隐藏链接，任务会以 0 分片完成、一个链接都拷不过去。
func (s *E2ETestSuite) TestSymlinkLinksRootOnlySymlinks() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-rootonly-src")
	dstDir := filepath.Join(s.mountA2, "symlink-rootonly-dst")
	tree := symlinkTree{links: map[string]string{
		"only-link.txt": "real-target",
		"only-dangling": "nowhere",
	}}
	s.writeSymlinkTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-rootonly",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		Links:         true,
	})
	s.Require().NoError(err, "create links task")
	s.Assert().True(task.Links)

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.Assert().Equal(1, final.ShardsTotal, "root-only symlinks should still produce one root-file shard")
	// 目标端只有还原出来的链接，没有普通文件，也没有 .rclonelink 中间文件。
	s.assertDestMatchesExceptLinks(dstDir, nil, tree.links)
	s.assertSymlinksRestored(dstDir, tree.links)
	s.assertAbsent(dstDir, "only-link.txt.rclonelink", "only-dangling.rclonelink")
	s.assertTransferStats(task.ID, rclonelinkFiles(tree))
}

// TestSymlinkLinksToDirectory 指向目录的符号链接按普通链接对象传输并原样还原，
// 不能被当成目录展开成一份重复内容。
func (s *E2ETestSuite) TestSymlinkLinksToDirectory() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-dirlink-src")
	dstDir := filepath.Join(s.mountA2, "symlink-dirlink-dst")
	tree := symlinkTree{
		files: map[string]string{"realdir/data.txt": "directory payload\n"},
		links: map[string]string{
			"dir-link":        "realdir",
			"nested/sub-link": "../realdir",
		},
	}
	s.writeSymlinkTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-dirlink",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		Links:         true,
	})
	s.Require().NoError(err, "create links task")
	s.Assert().True(task.Links)

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	// realdir、nested 各一个目录分片，根目录的 dir-link 一个散文件分片。
	s.Assert().Equal(3, final.ShardsTotal, "two directory shards plus one root-file shard")
	s.assertDestMatchesExceptLinks(dstDir, tree.files, tree.links)
	s.assertSymlinksRestored(dstDir, tree.links)
	s.assertAbsent(dstDir, "dir-link.rclonelink", "nested/sub-link.rclonelink")
	s.assertTransferStats(task.ID, rclonelinkFiles(tree))
}

// TestSymlinkLinksDirList 显式 dir_list 不走顶级扫描（不经过 WithLinks），但
// sel/** 过滤规则仍应匹配到链接传输时使用的 "<name>.rclonelink" 名字。
func (s *E2ETestSuite) TestSymlinkLinksDirList() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-dirlist-src")
	dstDir := filepath.Join(s.mountA2, "symlink-dirlist-dst")
	// shared 与根目录的 outside* 都在清单外，用于验证只搬 sel。
	s.writeTree(srcDir, map[string]string{
		"shared/payload.txt": "shared payload\n",
		"outside.txt":        "outside payload\n",
	})
	selected := symlinkTree{
		files: map[string]string{"sel/real.txt": "selected payload\n"},
		links: map[string]string{
			"sel/link":     "real.txt",
			"sel/dir-link": "../shared",
		},
	}
	s.writeSymlinkTree(srcDir, selected)
	s.Require().NoError(os.Symlink("outside.txt", filepath.Join(srcDir, "outside-link")))

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-dirlist",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		Links:         true,
		FilterType:    string(model.FilterDirList),
		FilterPaths:   []string{"sel"},
	})
	s.Require().NoError(err, "create links dir_list task")
	s.Assert().Equal(model.FilterDirList, task.FilterType)
	s.Assert().True(task.Links)

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.Assert().Equal(1, final.ShardsTotal, "one shard for the selected directory")
	s.assertDestMatchesExceptLinks(dstDir, selected.files, selected.links)
	s.assertSymlinksRestored(dstDir, selected.links)
	s.assertAbsent(dstDir, "shared", "outside.txt", "outside-link")
	s.assertTransferStats(task.ID, rclonelinkFiles(selected))
}

// TestSymlinkLinksReplacesDest 目标端已有同名普通文件或旧链接时，links 仍应把
// 名字还原成源端链接：rclone 写入翻译后的链接前会先移除目标路径上的现有条目。
func (s *E2ETestSuite) TestSymlinkLinksReplacesDest() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-replace-src")
	dstDir := filepath.Join(s.mountA2, "symlink-replace-dst")
	tree := symlinkTree{links: map[string]string{
		"link.txt":  "new-target",
		"alias.txt": "other-target",
	}}
	s.writeSymlinkTree(srcDir, tree)
	// 目标端预置：link.txt 是普通文件，alias.txt 是指向旧目标的链接。
	s.writeSymlinkTree(dstDir, symlinkTree{
		files: map[string]string{"link.txt": "stale\n"},
		links: map[string]string{"alias.txt": "old-target"},
	})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:           "e2e-symlink-replace",
		SourceFS:       remoteA + ":" + srcDir,
		DestinationFS:  remoteA + ":" + dstDir,
		Links:          true,
		ConflictPolicy: string(model.ConflictOverwrite),
	})
	s.Require().NoError(err, "create links task")
	s.Assert().Equal(model.ConflictOverwrite, task.ConflictPolicy)
	s.Assert().True(task.Links)

	s.waitCompleted(task.ID, 2*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	// 两个目标都变成源端链接：普通文件被替换，旧链接目标被更新。
	s.assertDestMatchesExceptLinks(dstDir, nil, tree.links)
	s.assertSymlinksRestored(dstDir, tree.links)
	s.assertAbsent(dstDir, "link.txt.rclonelink", "alias.txt.rclonelink")
	s.assertTransferStats(task.ID, rclonelinkFiles(tree))
}

// TestSymlinkLinksRejectsInsight insight 任务只有源端、没有 direct_local 计划，
// links 应在创建阶段被拒绝（现有跨 region 拒绝用例之外的另一条校验路径）。
func (s *E2ETestSuite) TestSymlinkLinksRejectsInsight() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-insight-src")
	s.writeSymlinkTree(srcDir, symlinkTree{links: map[string]string{"link.txt": "real.txt"}})

	status, body := s.serverClient.CreateTaskExpectError(ctx, clients.CreateTaskRequest{
		Name:     "e2e-symlink-insight-reject",
		TaskType: string(model.TaskTypeInsight),
		SourceFS: remoteA + ":" + srcDir,
		Links:    true,
	})
	s.Assert().Equal(400, status, "insight links should be rejected, body=%s", body)
	s.Assert().Contains(body, "links", "error should mention links restriction, body=%s", body)
}

// TestSymlinkLinksRejectsCrossRegion 跨 region 设置 links 应被 API 拒绝：links
// 只在同 region 文件系统之间的同步（direct_local）下才能还原真正的符号链接。
func (s *E2ETestSuite) TestSymlinkLinksRejectsCrossRegion() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-xr-src") // region-a
	dstDir := filepath.Join(s.mountB, "symlink-xr-dst")  // region-b

	status, body := s.serverClient.CreateTaskExpectError(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-xr-reject",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteB + ":" + dstDir,
		Links:         true,
	})
	s.Assert().Equal(400, status, "cross-region links should be rejected, body=%s", body)
	s.Assert().Contains(body, "links", "error should mention links restriction, body=%s", body)
}

// TestSymlinkLinksDanglingDirList dir_list 选中的目录里含悬空链接（目标不存在）：
// 悬空链接仍按链接对象传输并原样还原，不会因为目标不存在而报错或跳过。
func (s *E2ETestSuite) TestSymlinkLinksDanglingDirList() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-dangling-src")
	dstDir := filepath.Join(s.mountA2, "symlink-dangling-dst")
	selected := symlinkTree{
		files: map[string]string{"sel/real.txt": "selected\n"},
		links: map[string]string{
			"sel/to-file":  "real.txt",
			"sel/dangling": "does-not-exist",
		},
	}
	s.writeSymlinkTree(srcDir, selected)
	s.writeTree(srcDir, map[string]string{"outside.txt": "outside\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-dangling",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		Links:         true,
		FilterType:    string(model.FilterDirList),
		FilterPaths:   []string{"sel"},
	})
	s.Require().NoError(err, "create links dir_list task")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.Assert().Equal(1, final.ShardsTotal, "one shard for the selected directory")
	s.assertDestMatchesExceptLinks(dstDir, selected.files, selected.links)
	s.assertSymlinksRestored(dstDir, selected.links)
	s.assertAbsent(dstDir, "outside.txt")
	s.assertTransferStats(task.ID, rclonelinkFiles(selected))
}

// TestSymlinkLinksSkipPolicy conflict_policy=skip 与 links 共存：目标端已有同名
// 普通文件时，普通文件按 skip 不覆盖，链接仍被写入为链接（实测 FilesDone=1）。
func (s *E2ETestSuite) TestSymlinkLinksSkipPolicy() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-skippolicy-src")
	dstDir := filepath.Join(s.mountA2, "symlink-skippolicy-dst")
	tree := symlinkTree{
		files: map[string]string{"real.txt": "new content\n"},
		links: map[string]string{"link.txt": "real.txt"},
	}
	s.writeSymlinkTree(srcDir, tree)
	// 目标端预置同名普通文件
	s.Require().NoError(os.MkdirAll(dstDir, 0o755))
	s.Require().NoError(os.WriteFile(filepath.Join(dstDir, "link.txt"), []byte("stale\n"), 0o644))
	s.Require().NoError(os.WriteFile(filepath.Join(dstDir, "real.txt"), []byte("stale\n"), 0o644))

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:           "e2e-symlink-skippolicy",
		SourceFS:       remoteA + ":" + srcDir,
		DestinationFS:  remoteA + ":" + dstDir,
		Links:          true,
		ConflictPolicy: string(model.ConflictSkip),
	})
	s.Require().NoError(err, "create links skip task")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	// 链接覆盖了目标端的普通文件；real.txt 因 skip 保持旧内容。
	s.Assert().Equal(int64(1), final.FilesDone, "only the link is transferred")
	realContent, readErr := os.ReadFile(filepath.Join(dstDir, "real.txt"))
	s.Require().NoError(readErr, "read destination real.txt")
	s.Assert().Equal("stale\n", string(realContent), "skip policy must not overwrite real.txt")
	s.assertSymlinksRestored(dstDir, tree.links)
	s.assertAbsent(dstDir, "link.txt.rclonelink", "real.txt.rclonelink")
}

// TestSymlinkLinksMinAge min_age_days 与 links 共存：只断言任务完成且目标端与
// 汇报一致，不断言具体的过滤结果（min-age 与链接 mtime 的交互随 rclone 版本可能变化）。
func (s *E2ETestSuite) TestSymlinkLinksMinAge() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-minage-src")
	dstDir := filepath.Join(s.mountA2, "symlink-minage-dst")
	s.writeSymlinkTree(srcDir, symlinkTree{
		files: map[string]string{"old.txt": "old\n"},
		links: map[string]string{"newlink": "old.txt"},
	})
	s.setMtime(filepath.Join(srcDir, "old.txt"), time.Now(), 3*24*time.Hour)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-minage",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		Links:         true,
		MinAgeDays:    1,
	})
	s.Require().NoError(err, "create links min-age task")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	// 不断言具体文件数；只要求汇报与目标端实际一致。
	sizes := s.scanDir(dstDir)
	files, _ := sumSizes(sizes)
	s.Assert().Equal(files, final.FilesDone, "reported file count matches destination")
}

// TestSymlinkLinksDeepNesting 6 层深目录里的链接：链接本身不在浅层，验证递归
// 扫描能把它找出来并还原。
func (s *E2ETestSuite) TestSymlinkLinksDeepNesting() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-deep-src")
	dstDir := filepath.Join(s.mountA2, "symlink-deep-dst")
	tree := symlinkTree{
		files: map[string]string{"a/b/c/d/e/f.txt": "deep payload\n"},
		links: map[string]string{"a/b/c/d/link": "e/f.txt"},
	}
	s.writeSymlinkTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-deep",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		Links:         true,
	})
	s.Require().NoError(err, "create links deep task")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.Assert().Equal(1, final.ShardsTotal)
	s.assertDestMatchesExceptLinks(dstDir, tree.files, tree.links)
	s.assertSymlinksRestored(dstDir, tree.links)
	s.assertTransferStats(task.ID, rclonelinkFiles(tree))
}

// TestSymlinkLinksUnicodeNames 中文 + 空格的文件名与链接名：名字必须原样落地，
// 链接目标字符串也不能被改写。
func (s *E2ETestSuite) TestSymlinkLinksUnicodeNames() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-unicode-src")
	dstDir := filepath.Join(s.mountA2, "symlink-unicode-dst")
	tree := symlinkTree{
		files: map[string]string{"中文 文件.txt": "unicode payload\n"},
		links: map[string]string{"链接 文件": "中文 文件.txt"},
	}
	s.writeSymlinkTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-unicode",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		Links:         true,
	})
	s.Require().NoError(err, "create links unicode task")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.Assert().Equal(int64(2), final.FilesDone)
	s.assertDestMatchesExceptLinks(dstDir, tree.files, tree.links)
	s.assertSymlinksRestored(dstDir, tree.links)
}

// TestSymlinkLinksManyShards 三个子目录、dirs_per_shard=1 → 三个分片，每个分片
// 各含一个普通文件和一个链接：验证链接在多分片下都能正确还原，且分片计数一致。
func (s *E2ETestSuite) TestSymlinkLinksManyShards() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "symlink-shards-src")
	dstDir := filepath.Join(s.mountA2, "symlink-shards-dst")
	tree := symlinkTree{
		files: map[string]string{
			"d1/real1.txt": "one\n",
			"d2/real2.txt": "two\n",
			"d3/real3.txt": "three\n",
		},
		links: map[string]string{
			"d1/link1": "real1.txt",
			"d2/link2": "real2.txt",
			"d3/link3": "real3.txt",
		},
	}
	s.writeSymlinkTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-shards",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		Links:         true,
		DirsPerShard:  1,
	})
	s.Require().NoError(err, "create links many-shards task")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.Assert().Equal(3, final.ShardsTotal, "three directories, one per shard")
	s.assertDestMatchesExceptLinks(dstDir, tree.files, tree.links)
	s.assertSymlinksRestored(dstDir, tree.links)
	s.assertTransferStats(task.ID, rclonelinkFiles(tree))
}

// TestSymlinkLinksFileList 显式 file_list 选中符号链接。
//
// 已知缺陷：development 上 includeRules 只为条目发
// "/p" 与 "/p/**"，而 --links 下 rclone 把链接呈现为 "<name>.rclonelink"，
// 精确匹配落空 → 任务 completed 但一个链接都没拷。修复见 it 分支 78ecb80。
// 修复合并到 development 后删掉 Skip 即可验证。
func (s *E2ETestSuite) TestSymlinkLinksFileList() {
	s.T().Skip("known issue: file_list 选中符号链接在 development 上静默跳过（需要 78ecb80）")

	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "symlink-filelist-src")
	dstDir := filepath.Join(s.mountA2, "symlink-filelist-dst")
	tree := symlinkTree{
		files: map[string]string{"real.txt": "real payload\n", "other.txt": "not selected\n"},
		links: map[string]string{"link.txt": "real.txt"},
	}
	s.writeSymlinkTree(srcDir, tree)
	selected := symlinkTree{
		files: map[string]string{"real.txt": "real payload\n"},
		links: map[string]string{"link.txt": "real.txt"},
	}

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-filelist",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		Links:         true,
		FilterType:    string(model.FilterFileList),
		FilterPaths:   []string{"real.txt", "link.txt"},
	})
	s.Require().NoError(err, "create links file_list task")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.Assert().Equal(1, final.ShardsTotal)
	s.assertDestMatchesExceptLinks(dstDir, selected.files, selected.links)
	s.assertSymlinksRestored(dstDir, selected.links)
	s.assertAbsent(dstDir, "other.txt", "real.txt.rclonelink", "link.txt.rclonelink")
	s.assertTransferStats(task.ID, rclonelinkFiles(selected))
}

// TestSymlinkLinksManifestFileList manifest_mode 上传的 file_list 含链接行。
//
// 已知缺陷：development 上 Agent 没有清单改写逻辑
// （expandManifestForLinks），--files-from-raw 精确匹配落空 → 静默跳过。
// 修复见 it 分支 78ecb80。
func (s *E2ETestSuite) TestSymlinkLinksManifestFileList() {
	s.T().Skip("known issue: manifest file_list 选中符号链接在 development 上静默跳过（需要 78ecb80）")

	ctx := context.Background()
	srcDir := filepath.Join(s.mountA1, "symlink-manifest-src")
	dstDir := filepath.Join(s.mountA2, "symlink-manifest-dst")
	tree := symlinkTree{
		files: map[string]string{"real.txt": "real payload\n"},
		links: map[string]string{"link.txt": "real.txt"},
	}
	s.writeSymlinkTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-symlink-manifest",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		Links:         true,
		FilterType:    string(model.FilterFileList),
		ManifestMode:  true,
	})
	s.Require().NoError(err, "create links manifest task")
	s.Assert().Equal(model.TaskStatusImporting, task.Status)

	status, body := s.serverClient.UploadPathsFile(ctx, task.ID, "file_list", "links.txt", []byte("real.txt\nlink.txt\n"))
	s.Require().Equal(http.StatusAccepted, status, "upload manifest, body=%s", body)

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.Assert().Equal(2, final.ManifestLines)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)
	s.assertDestMatchesExceptLinks(dstDir, tree.files, tree.links)
	s.assertSymlinksRestored(dstDir, tree.links)
	s.assertAbsent(dstDir, "real.txt.rclonelink", "link.txt.rclonelink")
	s.assertTransferStats(task.ID, rclonelinkFiles(tree))
}
