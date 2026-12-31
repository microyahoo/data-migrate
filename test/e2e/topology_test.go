package e2e

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
	"github.com/microyahoo/dataflux/test/framework/testenv"
)

// sftpConfig 保存 worker 之间 SFTP 互传所需的连接信息。可通过环境变量覆盖，
// 以适配不同环境（本机默认 root@127.0.0.1 + ~/.ssh/id_rsa）。
type sftpConfig struct {
	host    string
	user    string
	port    string
	keyFile string
}

func sftpConfigFromEnv() sftpConfig {
	cfg := sftpConfig{
		host:    envOr("E2E_SFTP_HOST", "127.0.0.1"),
		user:    envOr("E2E_SFTP_USER", "root"),
		port:    envOr("E2E_SFTP_PORT", "22"),
		keyFile: envOr("E2E_SFTP_KEY_FILE", filepath.Join(os.Getenv("HOME"), ".ssh", "id_rsa")),
	}
	return cfg
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// setupTopology 按真实用户流程搭建两 region / 两 worker / 一个 SFTP remote：
//  1. 建两个自定义 region
//  2. 为每个 region 建本地挂载目录，起一个 worker（上报对应 region）
//  3. 等 worker 上线
//  4. 建一个开启 SFTP 的 local remote，覆盖两个挂载点
//  5. 等 worker 变 healthy（remote 配置下发完成、region 已知）
func (s *E2ETestSuite) setupTopology(ctx context.Context) {
	// 1. 两个 region
	for _, r := range []struct{ code, name string }{
		{regionACode, "E2E Region A"},
		{regionBCode, "E2E Region B"},
	} {
		_, err := s.serverClient.CreateRegion(ctx, r.code, r.name)
		s.Require().NoError(err, "create region %s", r.code)
		s.T().Logf("Region created: %s", r.code)
	}

	// 2. 挂载目录 + worker。region-a 有两个挂载点，用于验证同 region 下
	//    不同挂载点之间的拷贝。
	s.mountA1 = s.mustMountDir("e2e-mnt-a1")
	s.mountA2 = s.mustMountDir("e2e-mnt-a2")
	s.mountB = s.mustMountDir("e2e-mnt-b")

	s.manifestDirA = s.mustMountDir("e2e-manifests-a")
	s.manifestDirB = s.mustMountDir("e2e-manifests-b")
	s.Require().NoError(s.serverClient.UpdateRegionManifestDir(ctx, regionACode, s.manifestDirA))
	s.Require().NoError(s.serverClient.UpdateRegionManifestDir(ctx, regionBCode, s.manifestDirB))
	s.workerA = "e2e-worker-a"
	s.workerB = "e2e-worker-b"
	s.startWorker(ctx, s.workerA, regionACode)
	s.startWorker(ctx, s.workerB, regionBCode)

	// 3. 等上线
	for _, id := range []string{s.workerA, s.workerB} {
		s.Require().NoError(
			s.serverClient.WaitForWorkerOnline(ctx, id, 30*time.Second),
			"worker %s should come online", id)
		s.T().Logf("Worker %s is online", id)
	}

	// 4. 每个 region 一个 SFTP remote。key_file 走真实流程：server 会让该 region
	//    的一个 schedulable worker 读取私钥并转成 PEM 保存。
	//    注意：建一个 remote 会触发向所有 worker 推送配置，使它们短暂变为
	//    scheduling-disabled；因此建每个 remote 前，必须先等对应 region 的 worker
	//    恢复 schedulable，否则 server 找不到 worker 读 key 会返回 502。
	//    region-a 的 remote 覆盖两个挂载点，用于同 region 跨挂载点拷贝。
	sftp := sftpConfigFromEnv()
	s.remoteAInfo = s.createSFTPRemote(ctx, remoteA, regionACode, s.workerA, []string{s.mountA1, s.mountA2, s.manifestDirA}, sftp)
	s.remoteBInfo = s.createSFTPRemote(ctx, remoteB, regionBCode, s.workerB, []string{s.mountB, s.manifestDirB}, sftp)

	if os.Getenv("RUN_MANIFEST_TRANSFER_SCALE") == "true" {
		// Export the generated manifests so the destination Worker can stage its shards.
		exportDir := filepath.Join(s.env.WorkDir(), "agents", s.workerA, "sync-tasks")
		s.Require().NoError(os.MkdirAll(exportDir, 0755))
		s.createSFTPRemote(ctx, "e2e_manifest_stage", regionACode, s.workerA, []string{exportDir}, sftp)
	}

	// 5. 等 worker healthy（region 已知 + remote 配置下发完成）
	for _, id := range []string{s.workerA, s.workerB} {
		s.Require().NoError(
			s.serverClient.WaitForWorkerHealthy(ctx, id, 60*time.Second),
			"worker %s should become healthy", id)
		s.T().Logf("Worker %s is healthy", id)
	}
}

// mustMountDir 创建一个测试挂载目录并返回绝对路径。
func (s *E2ETestSuite) mustMountDir(prefix string) string {
	dir, err := os.MkdirTemp("", prefix+"-*")
	s.Require().NoError(err, "create mount dir %s", prefix)
	s.T().Logf("Mount dir created: %s", dir)
	return dir
}

// startWorker 起一个 agent 并登记 handle。
func (s *E2ETestSuite) startWorker(ctx context.Context, workerID, region string) testenv.AgentHandle {
	agentConfig := &testenv.AgentConfig{WorkerID: workerID, Region: region}
	if e2eMaxEnvelopeBytes > 0 {
		agentConfig.ExtraEnv = map[string]string{
			"DATAFLUX_AGENT_MAX_ENVELOPE_BYTES": strconv.FormatInt(e2eMaxEnvelopeBytes, 10),
		}
	}
	agent, err := s.env.StartAgent(ctx, agentConfig)
	s.Require().NoError(err, "start worker %s", workerID)
	s.agentHandles = append(s.agentHandles, agent)
	s.T().Logf("Worker %s started in region %s (PID: %d)", workerID, region, agent.GetPID())
	return agent
}

// createSFTPRemote 建一个开启 SFTP 的 local remote，归属指定 region，挂载到
// 指定目录（可多个）。两个 region 各一个这样的 remote，跨 region task 用它们
// 当两端。
//
// readerWorker 是该 region 里用来读 key_file 的 worker——建 remote 前先等它
// schedulable，避免 server 因为所有 worker 都处于 remote_config_pending 而找不到
// 可用 worker（返回 502）。
func (s *E2ETestSuite) createSFTPRemote(ctx context.Context, name, region, readerWorker string, mounts []string, sftp sftpConfig) *model.Remote {
	s.Require().NoError(
		s.serverClient.WaitForWorkerSchedulable(ctx, readerWorker, 60*time.Second),
		"worker %s should be schedulable before creating remote %s", readerWorker, name)

	remote, err := s.serverClient.CreateRemote(ctx, clients.CreateRemoteRequest{
		Name:        name,
		Type:        "local",
		MountPoints: mounts,
		Params: map[string]string{
			"dm_region":    region,
			"sftp_enabled": "true",
			"host":         sftp.host,
			"user":         sftp.user,
			"port":         sftp.port,
			"key_file":     sftp.keyFile,
		},
	})
	s.Require().NoError(err, "create sftp remote %s", name)
	s.T().Logf("Remote created: %s (region=%s mounts=%v sftp %s@%s)", name, region, mounts, sftp.user, sftp.host)
	return remote
}
