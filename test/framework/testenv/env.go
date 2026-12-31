package testenv

import (
	"context"
	"os"
	"strings"
	"time"
)

// KeepTemp reports whether test temp dirs should be kept for debugging.
//
// Set KEEP_E2E_TEMP=true (or 1) to retain /tmp/dataflux-test-* (server/agent
// logs, binaries, agent data) and the /tmp/e2e-* mount dirs after the suite
// finishes. Default false: TearDown removes the work dir and the suite removes
// the mount dirs.
func KeepTemp() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("KEEP_E2E_TEMP"))) {
	case "1", "true", "yes":
		return true
	}
	return false
}

// Environment 定义测试环境接口
type Environment interface {
	// Setup 初始化测试环境
	Setup(ctx context.Context) error

	// TearDown 清理测试环境
	TearDown(ctx context.Context) error

	// StartServer 启动 dataflux server
	StartServer(ctx context.Context, config *ServerConfig) (ServerHandle, error)

	// StartAgent 启动 dataflux agent
	StartAgent(ctx context.Context, config *AgentConfig) (AgentHandle, error)

	// GetDatabaseURL 获取数据库连接串
	GetDatabaseURL() string

	// GetServerEndpoint 获取 server 地址
	GetServerEndpoint() string

	// WaitForReady 等待环境就绪
	WaitForReady(ctx context.Context, timeout time.Duration) error

	// WorkDir 返回测试工作目录（server/agent 日志、二进制、agent 数据等）。
	WorkDir() string

	// SetAgentEnv 给之后启动的每个 agent 进程注入一个环境变量。
	SetAgentEnv(key, value string)
}

// ServerConfig 定义 server 启动配置
type ServerConfig struct {
	Port        int
	DatabaseURL string
	LogLevel    string
	ConfigPath  string
	// ExtraEnv adds environment variables to the server process. Used by tests
	// that need a production knob lowered so a small fixture exercises a
	// code path a real workload would need millions of rows to reach.
	ExtraEnv map[string]string
}

// AgentConfig 定义 agent 启动配置
type AgentConfig struct {
	WorkerID       string
	ServerEndpoint string
	LogLevel       string
	ConfigPath     string
	DataDir        string
	Region         string // worker 上报的 region，必须是 server 已知的 region
	// ExtraEnv adds environment variables to the agent process, mirroring
	// ServerConfig.ExtraEnv. Used to raise Agent-side knobs (such as the gRPC
	// receive limit) to match a Server configuration.
	ExtraEnv map[string]string
	// RcloneBinary overrides the rclone executable this agent supervises.
	// Empty uses the suite's downloaded rclone; tests point it at the
	// fault-injection shim under test/e2e/faultinject/rclone_flaky.
	RcloneBinary string
}

// ServerHandle 表示运行中的 server 实例
type ServerHandle interface {
	Stop(ctx context.Context) error
	Restart(ctx context.Context) error
	GetPID() int
	GetLogs() ([]byte, error)
	GetEndpoint() string
}

// AgentHandle 表示运行中的 agent 实例
type AgentHandle interface {
	Stop(ctx context.Context) error
	Restart(ctx context.Context) error
	GetWorkerID() string
	GetPID() int
	GetLogs() ([]byte, error)
}
