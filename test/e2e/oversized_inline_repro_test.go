package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
	"github.com/microyahoo/dataflux/test/framework/testenv"
	"google.golang.org/protobuf/proto"
)

const (
	// reproPathCount 与 reproPathBytes 共同构造超过 4 MiB 的单条 StartCopy：
	// 30,000 × 196 字节（路径 193 + tag/varint）= 5.88 MB。仍在 API 内联清单
	// 50,000 条 / 10 MiB 的限额内，因此能走真实创建任务的路径。
	reproPathCount = 30_000
	reproPathBytes = 193
	reproTransport = 4 << 20
)

// TestOversizedInlineCommandRepro 复现生产故障：file_list 的路径内联在
// StartCopy 命令里，分片只按条数切，少量长路径就能编码出超过 4 MiB 的命令
// （生产是 40 万条 ~12 字节路径）。Server 的 stream.Send 失败后整个 Connect
// 会话被打断，Agent 重连、投递又取回同一条命令，工作节点永远收不到它。
//
// 修复后（按编码字节预算切分 + publish 拒绝超大命令）任务应切成多片并完成。
// 用例只在生产字节预算下运行：套件默认把预算压到 4 KiB 供小 fixture 使用，
// 这里需要 E2E_INLINE_BATCH_BYTES=1048576 关掉那个测试专用压缩。
func (s *E2ETestSuite) TestOversizedInlineCommandRepro() {
	if e2eInlineBatchBytes < 1<<20 {
		s.T().Skip("set E2E_INLINE_BATCH_BYTES=1048576 to run the 4 MiB transport reproduction")
	}
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "oversized-inline-src")
	dstDir := filepath.Join(s.mountA2, "oversized-inline-dst")

	paths := reproPaths(reproPathCount)
	encoded := reproCommandBytes(paths)
	s.Require().Greater(encoded, reproTransport,
		"fixture must exceed the %d-byte transport limit, got %d bytes", reproTransport, encoded)
	// Two valid configurations: split under a production-sized inline budget
	// (default limits), or keep one command and raise BOTH the Server send and
	// Agent receive limits. The latter is what the configurable limit promises.
	wantSplit := e2eInlineBatchBytes < encoded
	if !wantSplit {
		s.Require().Greater(e2eMaxEnvelopeBytes, int64(encoded),
			"a single %d-byte command needs E2E_MAX_ENVELOPE_BYTES above it", encoded)
	}
	s.Require().NoError(os.MkdirAll(filepath.Join(srcDir, "d"), 0o755))
	if wantSplit {
		// The split path is asserted end to end (all paths copied), so it needs
		// real sources. The raised-limit path only proves the transport delivered
		// the single oversized command; missing sources make rclone fail fast
		// instead of spending minutes matching 30k include rules.
		for _, rel := range paths {
			s.Require().NoError(os.WriteFile(filepath.Join(srcDir, filepath.FromSlash(rel)), nil, 0o644))
		}
	}
	s.T().Logf("fixture: %d paths encode to %.2f MiB in one StartCopy (split=%t max_envelope=%d)",
		len(paths), float64(encoded)/(1<<20), wantSplit, e2eMaxEnvelopeBytes)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-oversized-inline-repro",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterFileList),
		FilterPaths:   paths,
	})
	s.Require().NoError(err, "create file_list task carrying an over-limit inline batch")
	s.T().Logf("Task created: %s", task.ID)

	// 等任务终态；一旦 Agent 日志里出现传输上限错误就提前结束，避免在修复前
	// 傻等到超时。生产上这个循环会持续到任务被删除。
	status := model.TaskStatus("")
	var transportErr string
	deadline := time.Now().Add(4 * time.Minute)
	for time.Now().Before(deadline) {
		if cur, getErr := s.serverClient.GetTask(ctx, task.ID); getErr == nil {
			status = cur.Status
			if status == model.TaskStatusCompleted || status == model.TaskStatusFailed || status == model.TaskStatusCanceled {
				break
			}
		}
		if line := oversizedTransportError(s.agentHandles); line != "" {
			transportErr = line
			break
		}
		time.Sleep(time.Second)
	}

	shards := s.listShardsDB(task.ID)
	var covered int64
	var failed int
	for _, shard := range shards {
		covered += shard.TotalFiles
		if shard.Status == model.ShardStatusFailed {
			failed++
		}
	}
	copied := len(s.scanDir(dstDir))
	worker, _ := s.serverClient.GetWorker(ctx, s.workerA)
	serverLogs, _ := s.serverHandle.GetLogs()
	guardTripped := strings.Contains(string(serverLogs), "Agent command too large")

	workerStatus := model.WorkerStatus("unknown")
	if worker != nil {
		workerStatus = worker.Status
	}
	s.T().Logf("final: status=%s shards=%d failed=%d covered=%d copied=%d worker=%s transport_error=%q guard_tripped=%t",
		status, len(shards), failed, covered, copied, workerStatus, transportErr, guardTripped)

	s.Assert().Empty(transportErr, "an oversized command must never reach stream.Send")
	s.Assert().False(guardTripped, "the fix must prevent the guard from firing, not merely survive it")
	s.Assert().Equal(model.WorkerStatusOnline, workerStatus, "the Worker session must survive")
	s.Assert().Equal(int64(len(paths)), covered, "the split must not drop paths")
	if wantSplit {
		s.Assert().Greater(len(shards), 1, "a %.2f MiB inline list must split by encoded size", float64(encoded)/(1<<20))
		s.Assert().Zero(failed, "every split shard must succeed")
		s.Assert().Equal(model.TaskStatusCompleted, status, "the task must complete instead of reconnecting forever")
		s.Assert().Equal(len(paths), copied, "every listed file must land")
		return
	}
	// Raised limits: the single 5.6 MiB command must traverse the transport and
	// reach the Agent. Sources are deliberately absent to keep rclone's
	// 30k-rule matching out of the test; whether the copy then reports zero
	// files or an error is irrelevant. What matters is that the command was
	// executed and the task reached a terminal state instead of reconnecting.
	s.Assert().Equal(1, len(shards), "a raised envelope limit must let the single %.2f MiB command through", float64(encoded)/(1<<20))
	s.Assert().True(status == model.TaskStatusCompleted || status == model.TaskStatusFailed,
		"the single oversized command must reach a terminal outcome, got %q", status)
	s.Assert().True(agentExecutedStartCopy(s.agentHandles, len(paths)),
		"the Agent log must show the oversized StartCopy was received and executed")
}

// reproPaths 生成长度恰为 reproPathBytes 的唯一相对路径。
func reproPaths(n int) []string {
	filler := strings.Repeat("p", reproPathBytes-13) // d/ + 6 位编号 + - + filler + .mp4 = 193
	paths := make([]string, n)
	for i := range paths {
		paths[i] = fmt.Sprintf("d/%06d-%s.mp4", i, filler)
	}
	return paths
}

// reproCommandBytes 按 Server 实际下发的 protobuf 形态计算命令大小。
func reproCommandBytes(paths []string) int {
	command := &agentv1.Command{
		Scope:  agentv1.CommandScope_COMMAND_SCOPE_ATTEMPT,
		Action: &agentv1.Command_StartCopy{StartCopy: &agentv1.StartCopy{Paths: paths}},
	}
	return proto.Size(command)
}

// agentExecutedStartCopy reports whether an Agent logged the start of a copy
// carrying the expected number of inline paths. It proves the over-limit
// command actually crossed the transport.
func agentExecutedStartCopy(handles []testenv.AgentHandle, files int) bool {
	for _, handle := range handles {
		logs, err := handle.GetLogs()
		if err != nil {
			continue
		}
		for _, entry := range parseStructuredLogs(logs) {
			if entry.message() == "rclone copy starting" && int(entry.numberField("files")) == files {
				return true
			}
		}
	}
	return false
}

// oversizedTransportError 在 Agent 日志里找 gRPC 发送上限错误。修复前 Server 的
// stream.Send 失败会以 ResourceExhausted 通知到 Agent 并打断会话。
func oversizedTransportError(handles []testenv.AgentHandle) string {
	for _, handle := range handles {
		logs, err := handle.GetLogs()
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(logs), "\n") {
			if strings.Contains(line, "trying to send message larger than max") ||
				strings.Contains(line, "ResourceExhausted") {
				return fmt.Sprintf("agent %s: %s", handle.GetWorkerID(), strings.TrimSpace(line))
			}
		}
	}
	return ""
}
