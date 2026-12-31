package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// 任务生命周期用例：删除、PATCH、重跑、停止、分享、可见性、查询。
//
// 注意认证环境：e2e 以 DATAFLUX_AUTH_DISABLED=true 运行，每个请求都被注入
// anonymousAdmin()（IsAdmin=true）。因此 "非 owner 读取" 无法构造，
// share / visibility 只验证能观测到的部分。

// TestTaskDeleteCompleted 删除已完成任务：先 202/204，随后任务从存储消失，
// 但已经拷贝的数据不受影响（删除任务不动目标端文件）。
func (s *E2ETestSuite) TestTaskDeleteCompleted() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "del-done-src")
	dstDir := filepath.Join(s.mountA2, "del-done-dst")
	files := map[string]string{"a.txt": "payload a\n", "b.txt": "payload b\n"}
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-del-done", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")
	s.waitCompleted(task.ID, 2*time.Minute)
	s.assertCopied(task.ID, dstDir, files)

	code, err := s.serverClient.DeleteTask(ctx, task.ID)
	s.Require().NoError(err, "delete completed task")
	s.Assert().Contains([]int{202, 204}, code)

	s.assertTaskGone(task.ID, 30*time.Second)
	// 删除任务不应删除已传输的数据。
	s.assertDestMatches(dstDir, files)
}

// TestTaskDeleteRunning 删除运行中的任务：请求被接受，任务最终消失。
// 不能断言目标端内容（取决于删除时刻已传了多少）。
func (s *E2ETestSuite) TestTaskDeleteRunning() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "del-running-src")
	dstDir := filepath.Join(s.mountA2, "del-running-dst")
	files := map[string]string{}
	for i := 0; i < 20; i++ {
		files[fmt.Sprintf("f/file-%02d.txt", i)] = strings.Repeat("x", 100000)
	}
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-del-running", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")

	// 等到任务真的开始跑再删，否则删的是还没启动的任务，测不到在途取消。
	// 分片处于 pending/running 即说明已进入执行阶段；用 task.Status 判断，
	// 因为新建任务的 status 从 pending 很快就跳到 running。
	running := s.waitTaskStatus(task.ID, 60*time.Second,
		model.TaskStatusRunning, model.TaskStatusCompleted)
	s.Require().NotEqual(model.TaskStatusCompleted, running.Status,
		"transfer finished before it could be deleted mid-flight; increase the payload size")

	code, err := s.serverClient.DeleteTask(ctx, task.ID)
	s.Require().NoError(err, "delete running task")
	s.Assert().Contains([]int{202, 204}, code)

	s.assertTaskGone(task.ID, 60*time.Second)
}

// TestTaskDeleteIdempotent 对同一任务连续删除两次：第一次接受，第二次 404
// （或同样 2xx），绝不能 500。
func (s *E2ETestSuite) TestTaskDeleteIdempotent() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "del-idem-src")
	dstDir := filepath.Join(s.mountA2, "del-idem-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-del-idem", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")
	s.waitCompleted(task.ID, 2*time.Minute)

	code1, err := s.serverClient.DeleteTask(ctx, task.ID)
	s.Require().NoError(err, "first delete")
	s.Assert().Contains([]int{202, 204}, code1)
	s.assertTaskGone(task.ID, 30*time.Second)

	code2, err := s.serverClient.DeleteTask(ctx, task.ID)
	s.Assert().NoError(err, "second delete must not be a server error")
	s.Assert().Equal(404, code2, "already-deleted task should report 404")
}

// TestTaskDeleteKeepsOtherTasks 删除一个任务不影响同源的其他任务。
func (s *E2ETestSuite) TestTaskDeleteKeepsOtherTasks() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "del-neighbor-src")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	var tasks []*model.Task
	for _, name := range []string{"del-neighbor-1", "del-neighbor-2"} {
		task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
			Name: name, SourceFS: remoteA + ":" + srcDir,
			DestinationFS: remoteA + ":" + filepath.Join(s.mountA2, name+"-dst"),
		})
		s.Require().NoError(err, "create %s", name)
		s.waitCompleted(task.ID, 2*time.Minute)
		tasks = append(tasks, task)
	}

	_, err := s.serverClient.DeleteTask(ctx, tasks[0].ID)
	s.Require().NoError(err, "delete first task")
	s.assertTaskGone(tasks[0].ID, 30*time.Second)

	// 第二个任务仍然读得到，内容也还在。
	survivor, err := s.serverClient.GetTask(ctx, tasks[1].ID)
	s.Require().NoError(err, "neighbor task should survive")
	s.Assert().Equal(model.TaskStatusCompleted, survivor.Status)
	s.assertDestMatches(filepath.Join(s.mountA2, "del-neighbor-2-dst"), map[string]string{"a.txt": "payload\n"})
}

// TestTaskPatchSchedule 给已完成任务设置 cron：200，schedule 与 next_run_at 被填充。
func (s *E2ETestSuite) TestTaskPatchSchedule() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "patch-sched-src")
	dstDir := filepath.Join(s.mountA2, "patch-sched-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-patch-sched", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")
	s.waitCompleted(task.ID, 2*time.Minute)

	code, body, err := s.serverClient.PatchTask(ctx, task.ID, map[string]any{"schedule": "*/5 * * * *"})
	s.Require().NoError(err, "patch schedule")
	s.Require().Equal(200, code, "patch should succeed, body=%s", body)

	updated, err := s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err, "get patched task")
	s.Assert().Equal("*/5 * * * *", updated.Schedule)
	s.Assert().NotNil(updated.NextRunAt, "next_run_at should be set for a scheduled task")
}

// TestTaskPatchRejectsInvalidCron 非法 cron 表达式：400，文案含 invalid schedule。
func (s *E2ETestSuite) TestTaskPatchRejectsInvalidCron() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "patch-badcron-src")
	dstDir := filepath.Join(s.mountA2, "patch-badcron-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-patch-badcron", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")
	s.waitCompleted(task.ID, 2*time.Minute)

	code, body, err := s.serverClient.PatchTask(ctx, task.ID, map[string]any{"schedule": "not a cron"})
	s.Require().NoError(err, "patch request should complete")
	s.Assert().Equal(400, code)
	s.Assert().Contains(body, "invalid schedule")

	// 被拒绝的 PATCH 不能改动任务。
	after, err := s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err, "get task")
	s.Assert().Empty(after.Schedule, "rejected patch must not persist a schedule")
}

// TestTaskPatchPriorityOnCompleted 终态任务不允许改优先级：409。
func (s *E2ETestSuite) TestTaskPatchPriorityOnCompleted() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "patch-prio-src")
	dstDir := filepath.Join(s.mountA2, "patch-prio-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-patch-prio", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")
	s.waitCompleted(task.ID, 2*time.Minute)

	code, body, err := s.serverClient.PatchTask(ctx, task.ID, map[string]any{"priority": 5})
	s.Require().NoError(err, "patch request should complete")
	s.Assert().Equal(409, code)
	s.Assert().Contains(body, "cannot change priority")
}

// TestTaskScanRerun 已完成任务连续重跑两轮：每轮 200，计数不累加。
// 非清单任务的重跑会删掉旧 shard 再重新扫描（doScan），所以 FilesDone 回到
// 本次文件数而不是翻倍；ShardsTotal 也不增长。
func (s *E2ETestSuite) TestTaskScanRerun() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "rerun-src")
	dstDir := filepath.Join(s.mountA2, "rerun-dst")
	files := map[string]string{"a.txt": "payload a\n", "b.txt": "payload b\n"}
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-rerun", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")
	first := s.waitCompleted(task.ID, 2*time.Minute)
	s.Assert().Equal(int64(2), first.FilesDone)

	for round := 0; round < 2; round++ {
		code, body := s.serverClient.ScanTaskExpectError(ctx, task.ID)
		s.Require().Equal(200, code, "scan round %d should be accepted, body=%s", round, body)
		s.Assert().Contains(body, "pending")

		final := s.waitCompleted(task.ID, 2*time.Minute)
		s.Assert().Equal(int64(2), final.FilesDone,
			"round %d: files_done must not accumulate across runs", round)
		s.Assert().Equal(1, final.ShardsTotal, "round %d: shard count must not grow", round)
	}

	s.assertDestMatches(dstDir, files)
}

// TestTaskScanRejectsImporting manifest 任务停在 importing 时重跑：409。
// 注意 pending 状态重跑是幂等 200，不能用来构造该拒绝路径。
func (s *E2ETestSuite) TestTaskScanRejectsImporting() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "scan-importing-src")
	dstDir := filepath.Join(s.mountA2, "scan-importing-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-scan-importing", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
		FilterType: string(model.FilterFileList), ManifestMode: true,
	})
	s.Require().NoError(err, "create manifest task")
	s.Require().Equal(model.TaskStatusImporting, task.Status, "manifest task should wait for upload")

	code, body := s.serverClient.ScanTaskExpectError(ctx, task.ID)
	s.Assert().Equal(409, code)
	s.Assert().Contains(body, "importing")
}

// TestTaskStopCompleted 对已完成任务调用 stop：409，文案含 already completed。
func (s *E2ETestSuite) TestTaskStopCompleted() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "stop-done-src")
	dstDir := filepath.Join(s.mountA2, "stop-done-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-stop-done", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")
	s.waitCompleted(task.ID, 2*time.Minute)

	code, body := s.serverClient.StopTask(ctx, task.ID)
	s.Assert().Equal(409, code)
	s.Assert().Contains(body, "already completed")
}

// TestTaskShareToken 签发分享 token：非空、URL-safe base64、长度 43（32 字节
// 无填充编码），并且带 token 能读到任务。
//
// 注意：auth 关闭时调用者是 admin，错误 token 也会 200，因此不断言"token 被拒绝"。
func (s *E2ETestSuite) TestTaskShareToken() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "share-src")
	dstDir := filepath.Join(s.mountA2, "share-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-share", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")
	s.waitCompleted(task.ID, 2*time.Minute)

	token, err := s.serverClient.ShareTask(ctx, task.ID)
	s.Require().NoError(err, "share task")
	s.Assert().Len(token, 43, "32 random bytes encode to 43 URL-safe base64 chars")
	s.Assert().Regexp(`^[A-Za-z0-9_-]+$`, token, "token must be URL-safe base64")

	shared, code, err := s.serverClient.GetTaskWithShare(ctx, task.ID, token)
	s.Require().NoError(err, "read task with share token")
	s.Assert().Equal(200, code)
	s.Assert().Equal(task.ID, shared.ID)
	// 不断言 token 是否从响应里抹掉：redaction 只在 shared=true（真正的非 owner
	// 访问）时生效，而 e2e 的 admin 身份让 loadTaskForRead 永远走 IsAdmin 分支，
	// shared 恒为 false。该行为由 internal/api/share_test.go 用真实非管理员
	// visitor 覆盖（TestShareTokenGrantsReadAccessToNonOwner）。

	// 再次签发会轮换 token。
	rotated, err := s.serverClient.ShareTask(ctx, task.ID)
	s.Require().NoError(err, "rotate share token")
	s.Assert().NotEqual(token, rotated, "re-minting must rotate the token")
}

// TestTaskVisibilityPublish 发布/取消发布：两次都 200，is_public 相应翻转。
func (s *E2ETestSuite) TestTaskVisibilityPublish() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "vis-src")
	dstDir := filepath.Join(s.mountA2, "vis-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-vis", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")
	s.waitCompleted(task.ID, 2*time.Minute)
	s.Assert().False(task.IsPublic, "new task is private by default")

	code, body, err := s.serverClient.SetTaskVisibility(ctx, task.ID, true)
	s.Require().NoError(err, "publish task")
	s.Assert().Equal(200, code)
	s.Assert().Contains(body, `"is_public":true`)

	published, err := s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err, "get published task")
	s.Assert().True(published.IsPublic)

	code, body, err = s.serverClient.SetTaskVisibility(ctx, task.ID, false)
	s.Require().NoError(err, "unpublish task")
	s.Assert().Equal(200, code)
	s.Assert().Contains(body, `"is_public":false`)

	unpublished, err := s.serverClient.GetTask(ctx, task.ID)
	s.Require().NoError(err, "get unpublished task")
	s.Assert().False(unpublished.IsPublic)
}

// TestTaskVisibilityRejectsInsight insight 任务不能发布：400。
func (s *E2ETestSuite) TestTaskVisibilityRejectsInsight() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "vis-insight-src")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		TaskType: "insight", Name: "e2e-vis-insight", SourceFS: remoteA + ":" + srcDir,
	})
	s.Require().NoError(err, "create insight task")

	code, body, _ := s.serverClient.SetTaskVisibility(ctx, task.ID, true)
	s.Assert().Equal(400, code, "insight tasks cannot be published, body=%s", body)
}

// TestTaskQueryAndStats 列表过滤与汇总：status 过滤只返回匹配项，
// stats 的 total / by_type.sync / active 与已建任务对得上。
func (s *E2ETestSuite) TestTaskQueryAndStats() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "query-src")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	completed, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-query-done", SourceFS: remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + filepath.Join(s.mountA2, "query-done-dst"),
	})
	s.Require().NoError(err, "create completed task")
	s.waitCompleted(completed.ID, 2*time.Minute)

	importing, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-query-importing", SourceFS: remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + filepath.Join(s.mountA2, "query-importing-dst"),
		FilterType:    string(model.FilterFileList), ManifestMode: true,
	})
	s.Require().NoError(err, "create importing task")
	s.Require().Equal(model.TaskStatusImporting, importing.Status)

	doneList, err := s.serverClient.ListTasks(ctx, map[string]string{"status": "completed", "size": "100"})
	s.Require().NoError(err, "list completed tasks")
	for _, t := range doneList {
		s.Assert().Equal(model.TaskStatusCompleted, t.Status, "status filter must only return completed")
	}
	s.Assert().NotEmpty(doneList)

	pendingImport, err := s.serverClient.ListTasks(ctx, map[string]string{"status": "importing", "size": "100"})
	s.Require().NoError(err, "list importing tasks")
	found := false
	for _, t := range pendingImport {
		s.Assert().Equal(model.TaskStatusImporting, t.Status)
		if t.ID == importing.ID {
			found = true
		}
	}
	s.Assert().True(found, "importing task should appear in importing list")

	total, active, byType, err := s.serverClient.TaskStats(ctx)
	s.Require().NoError(err, "task stats")
	s.Assert().GreaterOrEqual(total, 2, "stats.total counts every task")
	s.Assert().GreaterOrEqual(byType["sync"], 2, "both tasks are sync")
	s.Assert().GreaterOrEqual(active, 1, "the importing task is active")
}

// TestShardRetryAfterFailure 构造确定性失败（目标端同名路径是目录）→ shard 进
// failed → 修复冲突后手动重试 → shard 回 pending → 任务最终 completed，
// 且 FilesDone 只算本次传输（不因重试翻倍）。
func (s *E2ETestSuite) TestShardRetryAfterFailure() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "retry-src")
	dstDir := filepath.Join(s.mountA2, "retry-dst")
	s.failShardByDestDir(srcDir, dstDir, "a.txt")

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-retry", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")

	// Keep the scan and transfer budget in addition to the automatic retry delays.
	failureTimeout := 2 * time.Minute
	for retry := 1; retry <= model.DefaultMaxShardRetries; retry++ {
		failureTimeout += model.ShardRetryDelay(retry)
	}
	failed := s.waitTaskStatus(task.ID, failureTimeout, model.TaskStatusFailed, model.TaskStatusCompleted)
	s.Require().Equal(model.TaskStatusFailed, failed.Status, "destination conflict must fail the task")

	shards := s.listShardsDB(task.ID)
	s.Require().Len(shards, 1, "single-file source yields one shard")
	s.Require().Equal(model.ShardStatusFailed, shards[0].Status)
	s.Require().Equal(model.DefaultMaxShardRetries, shards[0].Retries, "automatic retries must exhaust the retry budget")

	// 修掉冲突再重试。
	s.Require().NoError(os.RemoveAll(filepath.Join(dstDir, "a.txt")))
	code, shard, body := s.serverClient.RetryShard(ctx, shards[0].ID)
	s.Require().Equal(200, code, "retry should be accepted, body=%s", body)
	s.Require().NotNil(shard)
	s.Assert().Equal(model.ShardStatusPending, shard.Status)

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.Assert().Equal(int64(1), final.FilesDone, "retry must not double-count files")
	s.assertDestMatches(dstDir, map[string]string{"a.txt": "payload\n"})
}

// TestShardRetryRejectsHealthy 对非失败分片重试：409。
func (s *E2ETestSuite) TestShardRetryRejectsHealthy() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "retry-ok-src")
	dstDir := filepath.Join(s.mountA2, "retry-ok-dst")
	s.writeTree(srcDir, map[string]string{"a.txt": "payload\n"})

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-retry-ok", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
	})
	s.Require().NoError(err, "create task")
	s.waitCompleted(task.ID, 2*time.Minute)

	shards := s.listShardsDB(task.ID)
	s.Require().NotEmpty(shards)
	code, _, body := s.serverClient.RetryShard(ctx, shards[0].ID)
	s.Assert().Equal(409, code, "only failed/interrupted shards can be retried, body=%s", body)
}

// TestRetryFailedShardsCoversWholeTask covers the bulk retry endpoint: it
// resets every failed shard of the task, not just the shard page the detail
// view happened to be showing, and the scheduler then re-runs all of them.
//
// The failed state is fabricated in PostgreSQL on purpose: the API cannot mark
// a healthy task failed, and waiting through three automatic backoffs per shard
// would add minutes to the suite. The retry itself and its dispatch go through
// the real API and Scheduler.
func (s *E2ETestSuite) TestRetryFailedShardsCoversWholeTask() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "retry-all-src")
	dstDir := filepath.Join(s.mountA2, "retry-all-dst")
	files := make(map[string]string, 12)
	paths := make([]string, 0, 12)
	for i := 0; i < 12; i++ {
		name := fmt.Sprintf("f%02d.txt", i)
		files[name] = fmt.Sprintf("payload-%02d\n", i)
		paths = append(paths, filepath.Join(srcDir, name))
	}
	s.writeTree(srcDir, files)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name: "e2e-retry-all", SourceFS: remoteA + ":" + srcDir, DestinationFS: remoteA + ":" + dstDir,
		FilterType: string(model.FilterFileList), FilterPaths: paths, FilesPerShard: 1,
	})
	s.Require().NoError(err, "create retry-all task")
	s.waitCompleted(task.ID, 2*time.Minute)

	shards := s.listShardsDB(task.ID)
	s.Require().Len(shards, len(paths), "one shard per file")

	// Fabricate every shard failing, then use the bulk retry. Twelve shards is
	// more than the ten-row shard page the old per-row loop could see.
	if _, err := s.dbClient.Exec(ctx, `UPDATE shards SET status='failed', last_error='fabricated for retry-all' WHERE task_id=$1`, task.ID); err != nil {
		s.Require().NoError(err, "fabricate failed shards")
	}
	if _, err := s.dbClient.Exec(ctx, `UPDATE tasks SET status='failed', last_error='fabricated for retry-all' WHERE id=$1`, task.ID); err != nil {
		s.Require().NoError(err, "fabricate failed task")
	}

	code, retried, body := s.serverClient.RetryFailedShards(ctx, task.ID)
	s.Require().Equal(200, code, "bulk retry should be accepted, body=%s", body)
	s.Assert().Equal(len(paths), retried, "every failed shard must be retried, not one page")

	s.waitCompleted(task.ID, 2*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertCopied(task.ID, dstDir, files)
}
