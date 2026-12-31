package e2e

import (
	"context"
	"net/http"
	"os"
	"time"

	"github.com/microyahoo/dataflux/test/framework/clients"
	"github.com/microyahoo/dataflux/test/framework/testenv"
)

// TestMountPointChangeRejectsStalePath 验证：remote 的挂载点被改掉后，引用旧挂载
// 点路径的新任务应被创建接口直接拒绝（而不是继续执行）。
//
// 复现用户场景：挂载点从 /mnt/sharedfs01/public-data 改成 /mnt/public-data 后，复制
// 一个仍指向旧前缀的任务，应当失败。
//
// 用独立的专用 remote（纯 local、不开 SFTP），避免影响共享拓扑；创建时校验是
// 纯路径逻辑，不依赖 worker 真实挂载，因此稳定。
func (s *E2ETestSuite) TestMountPointChangeRejectsStalePath() {
	ctx := context.Background()

	oldMount := s.mustMountDir("e2e-mp-old")
	newMount := s.mustMountDir("e2e-mp-new")
	defer func() {
		if testenv.KeepTemp() {
			s.T().Logf("KEEP_E2E_TEMP=true: keeping mount dirs %s, %s", oldMount, newMount)
			return
		}
		_ = os.RemoveAll(oldMount)
		_ = os.RemoveAll(newMount)
	}()

	const remoteName = "e2e_mp_remote"
	remote, err := s.serverClient.CreateRemote(ctx, clients.CreateRemoteRequest{
		Name:        remoteName,
		Type:        "local",
		MountPoints: []string{oldMount},
		Params:      map[string]string{"dm_region": regionACode},
	})
	s.Require().NoError(err, "create local remote with old mount point")

	// 1. 路径落在当前挂载点内 → 创建成功。
	okTask, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-mp-ok",
		SourceFS:      remoteName + ":" + oldMount + "/dataset",
		DestinationFS: remoteName + ":" + oldMount + "/backup",
	})
	s.Require().NoError(err, "task within current mount point should be accepted")
	s.T().Logf("task created within mount point: %s", okTask.ID)

	// 2. 把挂载点改成新路径（旧路径不再有效）。更新会触发 remote 配置下发，若上
	//    一次 sync 仍在进行可能短暂 409，带重试。
	s.Require().Eventually(func() bool {
		_, err := s.serverClient.UpdateRemote(ctx, remote.ID, clients.CreateRemoteRequest{
			MountPoints: []string{newMount},
		})
		return err == nil
	}, 30*time.Second, 500*time.Millisecond, "update remote mount point")

	// 3. 引用旧挂载点路径的任务 → 创建被拒（400）。
	status, body := s.serverClient.CreateTaskExpectError(ctx, clients.CreateTaskRequest{
		Name:          "e2e-mp-stale",
		SourceFS:      remoteName + ":" + oldMount + "/dataset",
		DestinationFS: remoteName + ":" + newMount + "/backup",
	})
	s.Assert().Equal(http.StatusBadRequest, status,
		"task referencing stale mount path should be rejected, body=%s", body)
	s.Assert().Contains(body, "挂载点", "error should explain the mount point mismatch, body=%s", body)
	s.T().Logf("stale-path task correctly rejected: %s", body)

	// 4. 用新挂载点路径则仍可创建成功。
	newTask, err := s.serverClient.CreateTask(ctx, clients.CreateTaskRequest{
		Name:          "e2e-mp-new",
		SourceFS:      remoteName + ":" + newMount + "/dataset",
		DestinationFS: remoteName + ":" + newMount + "/backup",
	})
	s.Require().NoError(err, "task within new mount point should be accepted")
	s.T().Logf("task created within new mount point: %s", newTask.ID)

	// 5. 重跑 step 1 建的老任务（其 source/dest 固化了旧挂载点路径）→ 应被拒。
	//    这覆盖“已有任务重跑”路径：不经创建校验，而是 scan 时校验。
	status, body = s.serverClient.ScanTaskExpectError(ctx, okTask.ID)
	s.Assert().Equal(http.StatusBadRequest, status,
		"rescanning a task with stale mount path should be rejected, body=%s", body)
	s.Assert().Contains(body, "挂载点", "rescan error should explain the mount point mismatch, body=%s", body)
	s.T().Logf("stale-path task rescan correctly rejected: %s", body)
}
