package e2e

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/test/framework/clients"
	"github.com/microyahoo/dataflux/test/framework/testenv"
	"github.com/stretchr/testify/suite"
)

// 测试拓扑：两个 region，各一个 worker。
//
//	region-a: worker-a，本地挂载 <workdir>/mnt-a
//	region-b: worker-b，本地挂载 <workdir>/mnt-b
//
// 一个开启 SFTP 的 local remote 覆盖两个挂载点，用于同 region 直搬与跨 region
// SFTP 搬运。
const (
	regionACode = "e2e_region_a"
	regionBCode = "e2e_region_b"
	// 每个 region 一个 local+sftp remote（dm_region 不同），这样
	// remoteA:... → remoteB:... 的 task 才是真正的跨 region，经 SFTP 桥接；
	// 而非共用一个 remote 被 scheduler 判成本地直搬。
	remoteA = "e2e_fs_a" // dm_region=region-a，挂 mountA
	remoteB = "e2e_fs_b" // dm_region=region-b，挂 mountB
)

// e2eMaxTopLevelEntries 是套件给 Agent 设的一级列举上限，见 SetupSuite。
// 默认压到 50，让超大源根用例不必造几十万条目。规模用例若要留在内联路径
// （不触发 >cap 的清单回退），用 E2E_MAX_TOP_LEVEL_ENTRIES 调高。
var e2eMaxTopLevelEntries = func() int {
	if raw := os.Getenv("E2E_MAX_TOP_LEVEL_ENTRIES"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return 50
}()

// e2eInlineBatchBytes 是套件给 server 设的内联路径字节预算，见 SetupSuite。
// 默认压到 4 KiB，几百条路径就能触发按大小切分片。复现 4 MiB 传输故障的用例
// 需要生产预算，用 E2E_INLINE_BATCH_BYTES=1048576 覆盖。
var e2eInlineBatchBytes = func() int {
	if raw := os.Getenv("E2E_INLINE_BATCH_BYTES"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return 4096
}()

// e2eMaxEnvelopeBytes raises both the Server's gRPC send limit and the Agent's
// receive limit. Zero keeps the production 4 MiB defaults. A raised value lets
// the reproduction test exercise the "operator raised the limit" path, where
// the Agent must accept a command the Server was configured to send.
var e2eMaxEnvelopeBytes = func() int64 {
	if raw := os.Getenv("E2E_MAX_ENVELOPE_BYTES"); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
			return n
		}
	}
	return 0
}()

// E2ETestSuite E2E 测试套件
type E2ETestSuite struct {
	suite.Suite
	env          testenv.Environment
	serverClient *clients.ServerClient
	dbClient     *clients.DatabaseClient

	serverHandle testenv.ServerHandle
	agentHandles []testenv.AgentHandle

	// suiteTornDown keeps the teardown idempotent: TearDownSuite and the
	// SetupSuite cleanup both call teardownEnvironment, and only the first
	// one actually stops processes.
	suiteTornDown bool

	// 真实拓扑的编排产物，供各用例使用
	workerA, workerB         string // worker ID
	mountA1, mountA2, mountB string // 两个 region 的本地挂载绝对路径
	// manifestDirA/B are the per-region shared manifest directories every Worker
	// in that region reports; they are also exposed over SFTP for cross-region
	// staging.
	manifestDirA, manifestDirB string
	remoteAInfo, remoteBInfo   *model.Remote // 建 remote 后的服务端视图（含默认参数）
}

// TestE2ESuite 运行 E2E 测试套件。
// 默认跳过（需要本地 PostgreSQL + 构建 server/agent），因此 `go test ./...`
// 和 `make test` / `make check` 不会触发。设置 RUN_E2E=true 显式开启，
// `make test-e2e` 会自动设置该变量。
func TestE2ESuite(t *testing.T) {
	if os.Getenv("RUN_E2E") != "true" {
		t.Skip("E2E tests skipped (set RUN_E2E=true to run; see `make test-e2e`)")
	}

	suite.Run(t, new(E2ETestSuite))
}

// SetupSuite 测试套件初始化
func (s *E2ETestSuite) SetupSuite() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	s.T().Log("========================================")
	s.T().Log("Setting up E2E test environment...")
	s.T().Log("========================================")

	// 创建本地环境
	// 使用本地 docker-compose PostgreSQL 或环境变量提供的 DSN
	// 默认使用 dataflux_test 数据库避免污染开发数据
	pgDSN := os.Getenv("DATAFLUX_PG_DSN")
	if pgDSN == "" {
		pgDSN = "postgres://dataflux:dataflux123@localhost:5432/dataflux_test?sslmode=disable"
	}

	// 先检查所有本地依赖，缺失则一次性报全并终止，避免跑到半路才神秘失败。
	s.Require().NoError(preflight(pgDSN, sftpConfigFromEnv()), "preflight check failed")

	env, err := testenv.NewLocalEnvironment(&testenv.LocalConfig{
		DatabaseType: "postgres",
		DatabaseURL:  pgDSN,
		ServerPort:   18080,
	})
	s.Require().NoError(err, "failed to create test environment")
	s.env = env
	// testify 在 SetupSuite 失败时不会调用 TearDownSuite。不注册 cleanup 的话，
	// SetupSuite 中途失败会把 server/agent 进程和 18080/19090/19091 端口留给
	// 下一次运行。
	s.T().Cleanup(s.teardownEnvironment)

	s.T().Log("Initializing test environment...")
	s.Require().NoError(s.env.Setup(ctx), "failed to setup environment")

	// 压低 Agent 的一级列举上限，让超大源根用例不必真的造出几十万个文件。
	// 上限是进程级的：所有不带显式 filter 的任务都走自动列举（doScan 的
	// default 分支），根目录条目数达到上限就会触发截断——修复后 sync 任务
	// 转为清单分片，landing/insight 保持整根分片。因此它必须高于其他用例
	// 源根下的条目数（目前最多 20 个，见 TestCancelTask），只有超大源根
	// 用例刻意超过它。
	s.env.SetAgentEnv("DATAFLUX_MAX_TOP_LEVEL_ENTRIES", strconv.Itoa(e2eMaxTopLevelEntries))

	// 清空业务表，确保从干净状态开始（workers/regions/remotes 持久化在 PG，
	// 不清会累积上一轮残留）。必须在 server 启动前，否则 server 会加载旧 worker。
	dbClient, err := clients.NewDatabaseClient(s.env.GetDatabaseURL())
	s.Require().NoError(err, "failed to create database client")
	s.dbClient = dbClient
	s.Require().NoError(s.dbClient.Reset(), "failed to reset database")

	// 启动 server
	s.T().Log("Starting dataflux server...")
	serverEnv := map[string]string{"DATAFLUX_INLINE_BATCH_BYTES": strconv.Itoa(e2eInlineBatchBytes)}
	if e2eMaxEnvelopeBytes > 0 {
		serverEnv["DATAFLUX_SERVER_MAX_ENVELOPE_BYTES"] = strconv.FormatInt(e2eMaxEnvelopeBytes, 10)
	}
	s.serverHandle, err = s.env.StartServer(ctx, &testenv.ServerConfig{
		// Lower the inline path budget so a few hundred paths exercise the
		// size-based shard split; production needs 400k paths to reach the
		// same point. Existing cases list a handful of paths, so the smaller
		// budget does not change what they assert.
		ExtraEnv: serverEnv,
	})
	s.Require().NoError(err, "failed to start server")
	s.T().Logf("Server started at: %s", s.serverHandle.GetEndpoint())

	s.serverClient = clients.NewServerClient(s.env.GetServerEndpoint())

	// 真实用户流程：建 region → 建挂载目录 → 起 worker（带 region）→ 建 remote。
	s.setupTopology(ctx)
	s.T().Logf("Test temp dirs: work=%s mounts=%s,%s,%s", s.env.WorkDir(), s.mountA1, s.mountA2, s.mountB)
	s.T().Logf("Set KEEP_E2E_TEMP=true to keep them after the run (default: removed)")

	s.T().Log("========================================")
	s.T().Log("E2E test environment ready!")
	s.T().Log("========================================")
}

// TearDownSuite 测试套件清理
func (s *E2ETestSuite) TearDownSuite() {
	s.teardownEnvironment()
}

func (s *E2ETestSuite) teardownEnvironment() {
	if s.suiteTornDown {
		return
	}
	s.suiteTornDown = true
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Minute)
	defer cancel()

	s.T().Log("========================================")
	s.T().Log("Tearing down E2E test environment...")
	s.T().Log("========================================")

	// 关闭数据库客户端
	if s.dbClient != nil {
		_ = s.dbClient.Close()
	}

	// 停止所有 agent
	for i, agent := range s.agentHandles {
		s.T().Logf("Stopping agent %s...", agent.GetWorkerID())
		if err := agent.Stop(ctx); err != nil {
			s.T().Logf("Warning: failed to stop agent %d: %v", i, err)
		}
	}

	// 停止 server
	if s.serverHandle != nil {
		s.T().Log("Stopping server...")
		if err := s.serverHandle.Stop(ctx); err != nil {
			s.T().Logf("Warning: failed to stop server: %v", err)
		}
	}

	// 清理挂载目录。KEEP_E2E_TEMP=true 时保留，便于排查失败用例。
	keepTemp := testenv.KeepTemp()
	for _, dir := range []string{s.mountA1, s.mountA2, s.mountB, s.manifestDirA, s.manifestDirB} {
		if dir == "" {
			continue
		}
		if keepTemp {
			s.T().Logf("KEEP_E2E_TEMP=true: keeping mount dir %s", dir)
			continue
		}
		if err := os.RemoveAll(dir); err != nil {
			s.T().Logf("Warning: failed to remove mount dir %s: %v", dir, err)
		}
	}

	// 清理环境
	if s.env != nil {
		if keepTemp {
			s.T().Logf("KEEP_E2E_TEMP=true: keeping work dir %s", s.env.WorkDir())
		}
		s.T().Log("Cleaning up test environment...")
		if err := s.env.TearDown(ctx); err != nil {
			s.T().Logf("Warning: failed to teardown environment: %v", err)
		}
	}

	s.T().Log("========================================")
	s.T().Log("E2E test environment cleaned up")
	s.T().Log("========================================")
}

// SetupTest 每个测试前的准备。
// 注意：不在此清理数据——region/worker/remote 是 suite 级共享拓扑，各用例用
// 独立的子目录/任务名互不干扰。清理只在 SetupSuite 开头做一次。
func (s *E2ETestSuite) SetupTest() {
	s.T().Logf("\n>>> Starting test: %s", s.T().Name())
}

// TearDownTest 每个测试后的清理
func (s *E2ETestSuite) TearDownTest() {
	s.T().Logf("<<< Finished test: %s\n", s.T().Name())
}
