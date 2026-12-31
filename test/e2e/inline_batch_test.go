package e2e

import (
	"context"
	"fmt"
	"path/filepath"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
)

// TestFileListSplitsByEncodedSize 内联 file_list 的每一片都随 StartCopy 命令
// 一起下发，命令太大（超过 server 的 4 MiB gRPC 发送上限）会断开会话，Agent
// 重连后同一个命令又被重投，工作节点永远连不上。
//
// 生产上 40 万条路径（约 12 字节/条）编码后约 6 MB 触发过这个故障。套件把
// server 的内联预算压到 e2eInlineBatchBytes，几百条路径即可走到同一条切分逻辑。
func (s *E2ETestSuite) TestFileListSplitsByEncodedSize() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "inline-split-src")
	dstDir := filepath.Join(s.mountA2, "inline-split-dst")

	// 足够多的路径，让总字节数明显超过 4 KiB：约 600 条 × 12 字节 ≈ 7 KiB。
	const fileCount = 600
	tree := make(map[string]string, fileCount)
	listed := make([]string, 0, fileCount)
	for i := 0; i < fileCount; i++ {
		name := fmt.Sprintf("a/%06d.mp4", i)
		tree[name] = fmt.Sprintf("payload %d\n", i)
		listed = append(listed, name)
	}
	s.writeTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-inline-batch-split",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterFileList),
		FilterPaths:   listed,
	})
	s.Require().NoError(err, "create file_list task")

	final := s.waitCompleted(task.ID, 3*time.Minute)
	s.assertShardsConsistent(task.ID)
	s.assertAllShardsLocal(task.ID)

	if final.ShardsTotal < 2 {
		s.Failf("shards", "task kept %d shard(s); a %d-path list exceeding the %d-byte budget must split",
			final.ShardsTotal, fileCount, e2eInlineBatchBytes)
	}

	// Every file must still be copied: the split must not drop paths.
	s.assertCopied(task.ID, dstDir, tree)

	// file_list shards prefill TotalFiles with their exact path count, which is
	// the coverage check the DB view exposes (ListShards does not select paths).
	shards := s.listShardsDB(task.ID)
	var total int64
	for _, shard := range shards {
		total += shard.TotalFiles
	}
	s.Assert().Equal(int64(fileCount), total, "shards together must cover every listed path")
}

// TestFileListSmallListStaysOneShard 小清单不该被切碎：字节预算只在真正需要时
// 才生效，否则分片数会无谓膨胀。
func (s *E2ETestSuite) TestFileListSmallListStaysOneShard() {
	ctx := context.Background()

	srcDir := filepath.Join(s.mountA1, "inline-single-src")
	dstDir := filepath.Join(s.mountA2, "inline-single-dst")

	tree := map[string]string{
		"a.txt": "alpha\n",
		"b.txt": "beta\n",
	}
	listed := []string{"a.txt", "b.txt"}
	s.writeTree(srcDir, tree)

	task, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-inline-batch-single",
		SourceFS:      remoteA + ":" + srcDir,
		DestinationFS: remoteA + ":" + dstDir,
		FilterType:    string(model.FilterFileList),
		FilterPaths:   listed,
	})
	s.Require().NoError(err, "create file_list task")

	final := s.waitCompleted(task.ID, 2*time.Minute)
	s.Assert().Equal(1, final.ShardsTotal, "two short paths fit one shard")
	s.assertCopied(task.ID, dstDir, tree)
}
