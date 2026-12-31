package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
)

// shardAssignment 是从 server 日志里解析出的一条 "assigned shard" 记录，
// 反映 scheduler 对某个 shard 的本地-vs-SFTP 传输决策。
type shardAssignment struct {
	shardID      string
	taskID       string
	workerID     string
	transferMode string
	srcFS        string
	dstFS        string
}

// isSFTP 判断某一端是否经 SFTP：rewritten endpoint 为 "remote:path" 形式表示
// 经网络（SFTP/S3）访问，裸绝对路径表示 worker 本地读写。
func isRemoteEndpoint(fs string) bool {
	// 绝对路径以 "/" 开头；"remote:path" 形式冒号在首段且不以 "/" 开头。
	if strings.HasPrefix(fs, "/") {
		return false
	}
	idx := strings.IndexByte(fs, ':')
	return idx > 0
}

// structuredLogEntry is one JSON log line emitted by the unified zap logger.
type structuredLogEntry map[string]any

func parseStructuredLogs(data []byte) []structuredLogEntry {
	var entries []structuredLogEntry
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		entry := structuredLogEntry{}
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		entries = append(entries, entry)
	}
	return entries
}

func (entry structuredLogEntry) message() string { return entry.stringField("msg") }

func (entry structuredLogEntry) stringField(key string) string {
	value, _ := entry[key].(string)
	return value
}

func (entry structuredLogEntry) numberField(key string) float64 {
	value, _ := entry[key].(float64)
	return value
}

// serverLogHasMessage reports whether the Server logged msg for taskID.
func (s *E2ETestSuite) serverLogHasMessage(taskID, message string) bool {
	_, ok := s.serverLogEntry(taskID, message)
	return ok
}

// serverLogEntry returns the last structured log entry carrying message for
// taskID, so a test can assert the fields of a per-task log line (e.g. the
// dir_entry_ignored count) instead of only its presence.
func (s *E2ETestSuite) serverLogEntry(taskID, message string) (structuredLogEntry, bool) {
	logs, err := s.serverHandle.GetLogs()
	if err != nil {
		return nil, false
	}
	var found structuredLogEntry
	for _, entry := range parseStructuredLogs(logs) {
		if entry.message() == message && entry.stringField("task_id") == taskID {
			found = entry
		}
	}
	return found, found != nil
}

// findShardAssignments 返回指定 task 的全部分片分配，按 shard ID 去重（重试会
// 产生同 shard ID 的多条记录，保留日志中最后一条即最新一次分配）。
//
// 多文件/多目录会切成多个分片，每个分片各一条 "assigned shard" 日志。断言传输
// 方式/pinned 时必须覆盖所有分片，而不是只看第一条。应在 task 到达终态后调用，
// 此时所有分片都已分配、日志定稿。
func (s *E2ETestSuite) findShardAssignments(taskID string) []shardAssignment {
	logs, err := s.serverHandle.GetLogs()
	s.Require().NoError(err, "read server logs")

	// 按 shard ID 去重，后出现的覆盖先前的（取最新一次分配）。
	latest := map[string]shardAssignment{}
	var order []string
	for _, entry := range parseStructuredLogs(logs) {
		if entry.message() != "scheduler: assigned shard via Agent" || entry.stringField("task_id") != taskID {
			continue
		}
		shardID := entry.stringField("shard_id")
		if shardID == "" {
			continue
		}
		if _, seen := latest[shardID]; !seen {
			order = append(order, shardID)
		}
		latest[shardID] = shardAssignment{
			shardID: shardID, taskID: taskID, workerID: entry.stringField("worker_id"),
			transferMode: entry.stringField("transfer_mode"),
			srcFS:        entry.stringField("src_fs"), dstFS: entry.stringField("dst_fs"),
		}
	}

	assigns := make([]shardAssignment, 0, len(order))
	for _, id := range order {
		assigns = append(assigns, latest[id])
	}
	s.Require().NotEmpty(assigns, "no shard assignment found for task %s", taskID)
	return assigns
}

// assertAllShardsLocal 断言 task 的每个分片都走本地直搬（direct_local，两端裸路径）。
func (s *E2ETestSuite) assertAllShardsLocal(taskID string) {
	for _, a := range s.findShardAssignments(taskID) {
		s.Assert().Equal("direct_local", a.transferMode,
			"shard %s should be local copy, got %s", a.shardID, a.transferMode)
		s.Assert().False(isRemoteEndpoint(a.srcFS), "shard %s src should be local: %s", a.shardID, a.srcFS)
		s.Assert().False(isRemoteEndpoint(a.dstFS), "shard %s dst should be local: %s", a.shardID, a.dstFS)
	}
}

// assertAllShardsSFTP 断言 task 的每个分片都经 SFTP 桥接（非 direct_local，且恰
// 有一端是 remote:path）。
func (s *E2ETestSuite) assertAllShardsSFTP(taskID string) {
	assigns := s.findShardAssignments(taskID)
	for _, a := range assigns {
		s.Assert().NotEqual("direct_local", a.transferMode,
			"shard %s must NOT be local copy", a.shardID)
		s.Assert().True(isRemoteEndpoint(a.srcFS) != isRemoteEndpoint(a.dstFS),
			"shard %s: exactly one side should be SFTP, got src=%s dst=%s", a.shardID, a.srcFS, a.dstFS)
	}
	s.T().Logf("task %s: %d shard(s) all via SFTP", taskID, len(assigns))
}

// assertAllShardsSourceLocal 断言 task 的每个分片都在源端所在工作节点上执行：
// 源端是本地路径、目标端是远端（S3）。用于 landing（本地 → S3）；warmup
// （S3 → 本地）需要对称的 destination_local 断言，目前 e2e 还没有 warmup 搬运用例。
func (s *E2ETestSuite) assertAllShardsSourceLocal(taskID string) {
	assigns := s.findShardAssignments(taskID)
	for _, a := range assigns {
		s.Assert().Equal("source_local", a.transferMode,
			"shard %s should run source_local, got %s", a.shardID, a.transferMode)
		s.Assert().False(isRemoteEndpoint(a.srcFS), "shard %s src should be local: %s", a.shardID, a.srcFS)
		s.Assert().True(isRemoteEndpoint(a.dstFS), "shard %s dst should be remote: %s", a.shardID, a.dstFS)
	}
	s.T().Logf("task %s: %d shard(s) all source_local", taskID, len(assigns))
}

// assertAllShardsPinnedTo 断言 task 的每个分片都分配给指定 worker（交叉验证
// 日志与 DB 两个来源的 worker_id 都一致）。
func (s *E2ETestSuite) assertAllShardsPinnedTo(taskID, workerID string) {
	for _, a := range s.findShardAssignments(taskID) {
		s.Assert().Equal(workerID, a.workerID,
			"shard %s (log) should be pinned to %s", a.shardID, workerID)
	}
	shards := s.listShardsDB(taskID)
	for _, sh := range shards {
		s.Assert().Equal(workerID, sh.WorkerID,
			"shard %s (db) should be pinned to %s", sh.ID, workerID)
	}
}

// listShardsDB 从数据库读取 task 的全部分片。
func (s *E2ETestSuite) listShardsDB(taskID string) []*model.Shard {
	shards, err := s.dbClient.ListShards(context.Background(), taskID)
	s.Require().NoError(err, "list shards from db for task %s", taskID)
	return shards
}

// assertTransferStats 断言 task 汇报的传输文件数和字节数与期望一致。files 是
// 本次应真正传输的文件（相对路径→内容），期望文件数 = len(files)，期望字节数 =
// 内容长度之和。三个来源都要对得上：
//   - task.FilesDone / BytesDone：finalize 时对分片求和写入的运行结果
//   - task.ShardFilesDone / ShardBytesDone：ReconcileTaskShardCounters 的聚合计数
//   - DB 中各分片 files_done / bytes_done 之和
//
// 应在 task 到达 completed 后调用，且只读一次 task、不等待：scheduler finalize 先
// ReconcileTaskShardCounters 再写终态，读到 completed 时所有计数都必须已是最终值。
func (s *E2ETestSuite) assertTransferStats(taskID string, files map[string]string) {
	wantFiles, wantBytes := wantTotals(files)

	task, err := s.serverClient.GetTask(context.Background(), taskID)
	s.Require().NoError(err, "get task %s", taskID)

	var dbFiles, dbBytes int64
	for _, sh := range s.listShardsDB(taskID) {
		dbFiles += sh.FilesDone
		dbBytes += sh.BytesDone
	}

	s.Assert().Equal(wantFiles, task.FilesDone, "task.files_done")
	s.Assert().Equal(wantBytes, task.BytesDone, "task.bytes_done")
	s.Assert().Equal(wantFiles, task.ShardFilesDone, "task.shard_files_done")
	s.Assert().Equal(wantBytes, task.ShardBytesDone, "task.shard_bytes_done")
	s.Assert().Equal(wantFiles, dbFiles, "sum(shards.files_done)")
	s.Assert().Equal(wantBytes, dbBytes, "sum(shards.bytes_done)")
	s.T().Logf("task %s: transferred %d file(s) / %d byte(s) as expected", taskID, wantFiles, wantBytes)
}

// scanTree 遍历 dir，返回普通文件的 相对路径→文件大小，以及既不是目录也不是普通
// 文件的条目（符号链接、设备文件等，目标端出现即视为异常）。dir 不存在时返回空
// （例如 dry_run 后目标目录根本没建）。
func scanTree(dir string) (sizes map[string]int64, others []string, err error) {
	sizes = map[string]int64{}
	err = filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		rel = filepath.ToSlash(rel)
		switch {
		case info.Mode().IsRegular():
			sizes[rel] = info.Size()
		case !info.IsDir():
			others = append(others, rel+" ("+info.Mode().String()+")")
		}
		return nil
	})
	if os.IsNotExist(err) {
		return sizes, nil, nil
	}
	return sizes, others, err
}

// scanDir 是 scanTree 的 suite 版本：只返回普通文件大小，遍历出错直接终止用例。
func (s *E2ETestSuite) scanDir(dir string) map[string]int64 {
	sizes, _, err := scanTree(dir)
	s.Require().NoError(err, "walk %s", dir)
	return sizes
}

// diffTree 把 dir 的实际落盘结果与期望 files（相对路径→内容）逐项比对，返回全部
// 不一致项；返回空表示完全匹配：
//   - 文件数、总字节数相同
//   - 不缺文件、不多文件，没有符号链接等非普通文件
//   - 每个文件大小相同，内容逐字节相同（不同时报出 sha256 和首个不同的偏移）
//
// 每次调用都会把实际扫描到的条目打到测试日志，便于定位差异。
func diffTree(t testing.TB, dir string, files map[string]string) ([]string, error) {
	t.Helper()
	actual, others, err := scanTree(dir)
	if err != nil {
		return nil, fmt.Errorf("walk %s: %w", dir, err)
	}
	scanned := make([]string, 0, len(actual))
	for rel := range actual {
		scanned = append(scanned, rel)
	}
	sort.Strings(scanned)
	t.Logf("diffTree: scanned %s: %d file(s)", dir, len(scanned))
	for _, rel := range scanned {
		t.Logf("  file %q (%d bytes)", rel, actual[rel])
	}
	for _, other := range others {
		t.Logf("  non-regular entry %s", other)
	}
	var diffs []string

	wantFiles, wantBytes := wantTotals(files)
	gotFiles, gotBytes := sumSizes(actual)
	if gotFiles != wantFiles {
		diffs = append(diffs, fmt.Sprintf("file count: want %d, got %d", wantFiles, gotFiles))
	}
	if gotBytes != wantBytes {
		diffs = append(diffs, fmt.Sprintf("total bytes: want %d, got %d", wantBytes, gotBytes))
	}
	for _, o := range others {
		diffs = append(diffs, "unexpected non-regular entry: "+o)
	}

	rels := make([]string, 0, len(files))
	for rel := range files {
		rels = append(rels, rel)
	}
	sort.Strings(rels)
	for _, rel := range rels {
		want := []byte(files[rel])
		size, ok := actual[rel]
		if !ok {
			diffs = append(diffs, "missing file: "+rel)
			continue
		}
		if size != int64(len(want)) {
			diffs = append(diffs, fmt.Sprintf("size of %s: want %d, got %d", rel, len(want), size))
		}
		got, err := os.ReadFile(filepath.Join(dir, rel))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		if !bytes.Equal(want, got) {
			diffs = append(diffs, fmt.Sprintf("content of %s differs at byte %d: want sha256=%x, got sha256=%x",
				rel, firstDiff(want, got), sha256.Sum256(want), sha256.Sum256(got)))
		}
	}

	var extra []string
	for rel := range actual {
		if _, ok := files[rel]; !ok {
			extra = append(extra, rel)
		}
	}
	sort.Strings(extra)
	for _, rel := range extra {
		diffs = append(diffs, "unexpected file: "+rel)
	}
	return diffs, nil
}

// firstDiff 返回 a、b 第一个不同字节的偏移（一个是另一个的前缀时返回较短者的长度）。
func firstDiff(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

// wantTotals 返回期望 files（相对路径→内容）的文件数和总字节数。
func wantTotals(files map[string]string) (count, bytes int64) {
	for _, content := range files {
		count++
		bytes += int64(len(content))
	}
	return count, bytes
}

// sumSizes 返回文件数和总字节数。
func sumSizes(sizes map[string]int64) (files, bytes int64) {
	for _, n := range sizes {
		files++
		bytes += n
	}
	return files, bytes
}

// assertDestMatches 实际遍历目标目录，断言它与 files 完全匹配（见 diffTree）：
// 文件数、总字节数、文件集合、每个文件的大小和内容，任何一项不符都失败。
func (s *E2ETestSuite) assertDestMatches(dir string, files map[string]string) {
	diffs, err := diffTree(s.T(), dir, files)
	s.Require().NoError(err)
	s.Assert().Empty(diffs, "destination %s does not match expected files:\n  %s", dir, strings.Join(diffs, "\n  "))
}

// assertCopied 是搬数据用例的统一终态校验（目标端在用例开始时为空）：
//
//	期望（用例写入的 files） == 目标端实际（遍历落盘结果） == 任务汇报（task/分片计数）
//
// assertDestMatches 保证 目标端实际 == 期望，assertTransferStats 保证 任务汇报 ==
// 期望，两者都通过即三者一致；任一侧偏了，失败信息会指明是目标端还是汇报。
func (s *E2ETestSuite) assertCopied(taskID, dstDir string, files map[string]string) {
	s.assertDestMatches(dstDir, files)
	s.assertTransferStats(taskID, files)
}

// assertShardsConsistent 交叉验证分片数据的一致性，不只依赖日志：
//   - 日志解析出的分片数 == DB 中的分片数 == task.ShardsTotal（三方一致）
//   - 完成态任务：DB 中每个分片 status 都是 succeeded
//
// 应在 task 到达 completed 后调用。
func (s *E2ETestSuite) assertShardsConsistent(taskID string) {
	ctx := context.Background()

	logShards := s.findShardAssignments(taskID)
	dbShards := s.listShardsDB(taskID)

	task, err := s.serverClient.GetTask(ctx, taskID)
	s.Require().NoError(err, "get task %s", taskID)

	// 三方分片数一致
	s.Assert().Equal(len(dbShards), len(logShards),
		"shard count mismatch: db=%d log=%d", len(dbShards), len(logShards))
	s.Assert().Equal(len(dbShards), task.ShardsTotal,
		"shard count mismatch: db=%d task.ShardsTotal=%d", len(dbShards), task.ShardsTotal)

	// 完成态：每个分片都 succeeded
	for _, sh := range dbShards {
		s.Assert().Equal(model.ShardStatusSucceeded, sh.Status,
			"shard %s should be succeeded, got %s", sh.ID, sh.Status)
	}
	s.T().Logf("task %s: %d shard(s) consistent (db=log=ShardsTotal, all succeeded)", taskID, len(dbShards))
}

// assertTaskGone 轮询直到 GetTask 返回 404。删除是异步的：DELETE 先写
// deleting tombstone，等所有 shard 到达终态后才删行，因此不能假设删除返回后
// 立刻查不到。
func (s *E2ETestSuite) assertTaskGone(taskID string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		// GetTaskWithShare 对非 200 也返回非 nil error，因此只按状态码判断。
		_, code, _ := s.serverClient.GetTaskWithShare(context.Background(), taskID, "")
		if code == http.StatusNotFound {
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	s.Failf("task not deleted", "task %s was still present after %s", taskID, timeout)
}

// waitTaskStatus 轮询任务直到到达任一目标状态，返回最后一次读到的任务。
// 超时则 fail。
func (s *E2ETestSuite) waitTaskStatus(taskID string, timeout time.Duration, want ...model.TaskStatus) *model.Task {
	deadline := time.Now().Add(timeout)
	var last *model.Task
	for time.Now().Before(deadline) {
		task, err := s.serverClient.GetTask(context.Background(), taskID)
		if err == nil && task != nil {
			last = task
			for _, w := range want {
				if task.Status == w {
					return task
				}
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	if last != nil {
		s.Failf("task status timeout", "task %s stuck at %s (want one of %v) last_error=%q", taskID, last.Status, want, last.LastError)
	} else {
		s.Failf("task status timeout", "task %s never became readable (want one of %v)", taskID, want)
	}
	return last
}

// failShardByDestDir 在目标端预置一个与源文件同名的目录，制造确定性传输失败：
// rclone 报 "can't move object - incompatible remotes"，shard 进 failed，
// 耗尽自动重试次数后任务进 failed。清理方式是删掉那个目录后重试 shard。
func (s *E2ETestSuite) failShardByDestDir(srcDir, dstDir, rel string) {
	s.writeTree(srcDir, map[string]string{rel: "payload\n"})
	s.Require().NoError(os.MkdirAll(filepath.Join(dstDir, rel), 0o755))
}
