package testenv

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"github.com/google/uuid"
	dbmigrations "github.com/microyahoo/dataflux/migrations"
)

// repoRoot 返回仓库根目录（含 go.mod 的目录）。
// 通过本源文件的编译期路径向上查找，与进程的工作目录和部署环境无关。
func repoRoot() (string, error) {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		return "", fmt.Errorf("cannot resolve caller path")
	}
	dir := filepath.Dir(thisFile)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod not found above %s", thisFile)
		}
		dir = parent
	}
}

// 测试专用端口，刻意避开开发环境默认端口（8080/9090 等），避免与本地
// docker-compose / 手动起的服务冲突。agent 的 admin 与 rclone RC 端口在各自
// 基址上按 agent 序号递增。
const (
	defaultServerPort  = 18080 // server HTTP
	defaultGRPCPort    = 19090 // agent 控制面 gRPC
	defaultMetricsPort = 19091 // server Prometheus metrics
	agentAdminPortBase = 19081 // 第 i 个 agent 的 admin 端口 = base + i
	rcloneRCPortBase   = 15572 // 第 i 个 agent 的 rclone RC 端口 = base + i
	maxReservedAgents  = 16    // 预留的 agent 端口段上限，用于跑前清理扫描
)

// LocalEnvironment 本地进程测试环境
type LocalEnvironment struct {
	config       *LocalConfig
	serverHandle *LocalServerHandle
	agentHandles []*LocalAgentHandle
	daemons      []*exec.Cmd
	workDir      string
	ownWorkDir   bool              // workDir 由本框架创建（而非调用方指定），TearDown 才可删除
	rcloneBinary string            // 自动下载的 rclone 路径，多个 agent 共用（首个 agent 下载）
	agentEnv     map[string]string // 额外注入每个 agent 进程的环境变量
}

// LocalConfig 本地环境配置
type LocalConfig struct {
	DatabaseType string // sqlite or postgres
	DatabaseURL  string // 如果为空则创建临时 SQLite
	ServerPort   int    // HTTP 端口
	GRPCPort     int    // gRPC 端口
	MetricsPort  int    // Prometheus metrics 端口
	WorkDir      string // 测试工作目录
}

// NewLocalEnvironment 创建本地测试环境
func NewLocalEnvironment(config *LocalConfig) (*LocalEnvironment, error) {
	ownWorkDir := config.WorkDir == ""
	if ownWorkDir {
		workDir, err := os.MkdirTemp("", "dataflux-test-*")
		if err != nil {
			return nil, fmt.Errorf("create work dir: %w", err)
		}
		config.WorkDir = workDir
	}

	if config.ServerPort == 0 {
		config.ServerPort = defaultServerPort
	}

	if config.GRPCPort == 0 {
		config.GRPCPort = defaultGRPCPort
	}

	if config.MetricsPort == 0 {
		config.MetricsPort = defaultMetricsPort
	}

	return &LocalEnvironment{
		config:     config,
		workDir:    config.WorkDir,
		ownWorkDir: ownWorkDir,
	}, nil
}

func (e *LocalEnvironment) Setup(ctx context.Context) error {
	// 如果使用 PostgreSQL，确保有 DSN
	if e.config.DatabaseType == "postgres" && e.config.DatabaseURL == "" {
		return fmt.Errorf("postgres DatabaseURL is required")
	}

	// 清理上一轮可能残留的测试进程（崩溃 / 超时 / 中断导致 TearDown 未执行时，
	// 残留的 server/agent/rclone 会占着测试端口，使本轮启动失败）。
	reapStalePorts(e.reservedPorts())

	// 运行数据库迁移
	if err := e.runMigrations(ctx); err != nil {
		return fmt.Errorf("run migrations: %w", err)
	}

	return nil
}

// reservedPorts 返回本框架使用的测试端口：server HTTP / gRPC，以及预留给
// agent 的 admin 与 rclone RC 端口段。agent 数量在 Setup 时未知，这里按
// 一个宽松上限（maxReservedAgents）扫描对应端口段。
func (e *LocalEnvironment) reservedPorts() []int {
	ports := []int{e.config.ServerPort, e.config.GRPCPort, e.config.MetricsPort}
	for i := 0; i < maxReservedAgents; i++ {
		ports = append(ports, agentAdminPortBase+i, rcloneRCPortBase+i,
			// The fault-injection shim runs the real rclone on the RC port
			// plus flakyRCPortOffset (see test/e2e/faultinject/rclone_flaky).
			rcloneRCPortBase+flakyRCPortOffset+i)
	}
	return ports
}

// flakyRCPortOffset mirrors the shim's offset so a crashed run's real rclone
// is cleaned up before the next one binds the port.
const flakyRCPortOffset = 1000

func (e *LocalEnvironment) runMigrations(ctx context.Context) error {
	// 直接调用内嵌的迁移包，避免 `go run` 子进程和工具链依赖。
	if err := dbmigrations.Up(ctx, e.config.DatabaseURL); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}
	return nil
}

// buildBinary 在仓库根目录下 go build 指定包到 outPath。
// E2E 需要真实进程，因此 server/agent 仍需编译为独立二进制。
func (e *LocalEnvironment) buildBinary(ctx context.Context, outPath, pkg string) error {
	root, err := repoRoot()
	if err != nil {
		return fmt.Errorf("locate repo root: %w", err)
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-o", outPath, pkg)
	cmd.Dir = root
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("build %s: %w, output: %s", pkg, err, output)
	}
	return nil
}

func (e *LocalEnvironment) TearDown(ctx context.Context) error {
	// 停止所有 agent
	for _, agent := range e.agentHandles {
		_ = agent.Stop(ctx)
	}
	e.agentHandles = nil
	for _, daemon := range e.daemons {
		killGroup(daemon.Process.Pid)
		_ = daemon.Wait()
	}
	e.daemons = nil

	// 停止 server
	if e.serverHandle != nil {
		_ = e.serverHandle.Stop(ctx)
		e.serverHandle = nil
	}

	// 清理工作目录（server/agent 日志、二进制、agent 数据）。调用方显式指定的
	// WorkDir 不动；KEEP_E2E_TEMP=true 时保留，便于排查失败用例。
	if e.ownWorkDir && e.workDir != "" && !KeepTemp() {
		_ = os.RemoveAll(e.workDir)
	}

	return nil
}

// WorkDir 返回测试工作目录。
func (e *LocalEnvironment) WorkDir() string {
	return e.workDir
}

// SetAgentEnv 给之后启动的每个 agent 进程注入一个环境变量。
func (e *LocalEnvironment) SetAgentEnv(key, value string) {
	if e.agentEnv == nil {
		e.agentEnv = map[string]string{}
	}
	e.agentEnv[key] = value
}

func (e *LocalEnvironment) StartServer(ctx context.Context, config *ServerConfig) (ServerHandle, error) {
	if config == nil {
		config = &ServerConfig{}
	}
	if config.Port == 0 {
		config.Port = e.config.ServerPort
	}
	if config.DatabaseURL == "" {
		config.DatabaseURL = e.config.DatabaseURL
	}
	if config.LogLevel == "" {
		config.LogLevel = "info"
	}

	// 构建 server 二进制
	serverBin := filepath.Join(e.workDir, "dataflux-server")
	if err := e.buildBinary(ctx, serverBin, "./cmd/server"); err != nil {
		return nil, err
	}

	// 启动 server：地址用命令行参数，其余经 DATAFLUX_* 环境变量注入。
	// server 没有 --auth-disabled flag，auth 只能通过 DATAFLUX_AUTH_DISABLED 关闭。
	// metrics 端口必须显式指定：默认值 :9091 与本地开发 server 冲突时，
	// server 会直接退出，测试只能看到后续请求被拒，排查成本很高。
	cmd := exec.CommandContext(context.Background(), serverBin,
		"--addr", fmt.Sprintf(":%d", config.Port),
		"--grpc-addr", fmt.Sprintf(":%d", e.config.GRPCPort),
		"--metrics-addr", fmt.Sprintf(":%d", e.config.MetricsPort),
	)
	cmd.Env = append(os.Environ(),
		fmt.Sprintf("DATAFLUX_PG_DSN=%s", config.DatabaseURL),
		fmt.Sprintf("DATAFLUX_LOG_LEVEL=%s", config.LogLevel),
		"DATAFLUX_AUTH_DISABLED=true", // 测试环境关闭认证
	)
	for key, value := range config.ExtraEnv {
		cmd.Env = append(cmd.Env, key+"="+value)
	}
	// 独立进程组：停止时可整组杀掉，连带回收 fork 出的子进程。
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	// 创建日志文件
	logFile, err := os.Create(filepath.Join(e.workDir, "server.log"))
	if err != nil {
		return nil, fmt.Errorf("create server log: %w", err)
	}
	cmd.Stdout = logFile
	cmd.Stderr = logFile

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start server: %w", err)
	}

	handle := &LocalServerHandle{
		cmd:      cmd,
		logFile:  logFile,
		endpoint: fmt.Sprintf("http://localhost:%d", config.Port),
	}
	e.serverHandle = handle

	// 等待 server 就绪
	if err := e.waitForServerReady(ctx, handle.endpoint); err != nil {
		_ = handle.Stop(ctx)
		return nil, err
	}

	return handle, nil
}

// waitForServerReady polls /readyz until the Server is the primary. It must
// not treat "process is listening" as ready: leader election is a PostgreSQL
// lease with a 30s TTL, so a Server started right after a previous run can
// spend that long as standby, and mutations return 503 until it wins.
func (e *LocalEnvironment) waitForServerReady(ctx context.Context, endpoint string) error {
	// The lease TTL is 30s; allow one full TTL plus the election retry window.
	deadline := time.Now().Add(75 * time.Second)
	client := &http.Client{Timeout: 2 * time.Second}
	var last string
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/readyz", nil)
		if err == nil {
			resp, reqErr := client.Do(req)
			if reqErr == nil {
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return nil
				}
				last = resp.Status
			} else {
				last = reqErr.Error()
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
	return fmt.Errorf("timeout waiting for server to become primary (last: %s)", last)
}

func (e *LocalEnvironment) StartAgent(ctx context.Context, config *AgentConfig) (AgentHandle, error) {
	if config == nil {
		return nil, fmt.Errorf("agent config is required")
	}
	if config.WorkerID == "" {
		return nil, fmt.Errorf("worker_id is required")
	}
	if config.ServerEndpoint == "" {
		// 使用 gRPC 端口而不是 HTTP 端口
		config.ServerEndpoint = fmt.Sprintf("localhost:%d", e.config.GRPCPort)
	}
	if config.LogLevel == "" {
		config.LogLevel = "info"
	}
	if config.DataDir == "" {
		config.DataDir = filepath.Join(e.workDir, "agents", config.WorkerID)
	}
	if config.Region == "" {
		return nil, fmt.Errorf("agent region is required (worker %s)", config.WorkerID)
	}

	// 创建 agent 数据目录
	if err := os.MkdirAll(config.DataDir, 0755); err != nil {
		return nil, fmt.Errorf("create agent data dir: %w", err)
	}

	// 构建 agent 二进制（多个 agent 共用，仅首次构建）
	agentBin := filepath.Join(e.workDir, "dataflux-agent")
	if _, err := os.Stat(agentBin); os.IsNotExist(err) {
		if err := e.buildBinary(ctx, agentBin, "./cmd/agent"); err != nil {
			return nil, err
		}
	}

	// 自动下载 rclone（与 CI/生产同版本），避免依赖机器预装。多 agent 共用，
	// 仅首个 agent 触发下载。
	if e.rcloneBinary == "" {
		bin, err := e.ensureRclone(ctx)
		if err != nil {
			return nil, fmt.Errorf("ensure rclone: %w", err)
		}
		e.rcloneBinary = bin
	}
	// 注入用例用 shim 包住真实 rclone；shim 通过环境变量找到真实二进制。
	rcloneBin := config.RcloneBinary
	if rcloneBin == "" {
		rcloneBin = e.rcloneBinary
	}

	// 每个 agent 使用不同的 admin 端口和 rclone RC 端口避免冲突
	agentIndex := len(e.agentHandles)
	if agentIndex >= maxReservedAgents {
		return nil, fmt.Errorf("too many agents: %d exceeds reserved port range (%d)", agentIndex+1, maxReservedAgents)
	}
	adminPort := agentAdminPortBase + agentIndex
	rcloneRCPort := rcloneRCPortBase + agentIndex

	// 每个 agent 使用独立的 rclone 配置和日志，避免端口冲突
	rcloneConfig := filepath.Join(config.DataDir, "rclone.conf")
	rcloneLog := filepath.Join(config.DataDir, "rclone.log")

	// 创建空的 rclone 配置文件
	if err := os.WriteFile(rcloneConfig, []byte(""), 0644); err != nil {
		return nil, fmt.Errorf("create rclone config: %w", err)
	}

	// 启动 agent（通过命令行参数传递 rclone 配置，而不是环境变量）
	cmd := exec.CommandContext(context.Background(), agentBin,
		"--worker-id", config.WorkerID,
		"--server", config.ServerEndpoint,
		"--worker-dir", config.DataDir,
		"--admin-addr", fmt.Sprintf("127.0.0.1:%d", adminPort),
		"--rc-addr", fmt.Sprintf("127.0.0.1:%d", rcloneRCPort),
		"--rclone-binary", rcloneBin,
		"--rclone-config", rcloneConfig,
		"--rclone-log", rcloneLog,
		"--rclone-log-level", "DEBUG", // 测试默认开 DEBUG，便于排查 SFTP/传输问题
		"--region", config.Region,
		"--state", filepath.Join(config.DataDir, fmt.Sprintf("state-%s.db", config.WorkerID)),
	)

	cmd.Env = append(os.Environ(),
		fmt.Sprintf("DATAFLUX_LOG_LEVEL=%s", config.LogLevel),
		"DATAFLUX_AGENT_STATE_DIR="+config.DataDir,
	)
	// 全局 agentEnv 先注入，per-agent 的 ExtraEnv 后注入，后者覆盖同名键。
	for k, v := range e.agentEnv {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	for key, value := range config.ExtraEnv {
		cmd.Env = append(cmd.Env, key+"="+value)
	}
	// 独立进程组：停止时可整组杀掉，连带回收 agent fork 的 rclone 子进程。
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	// 创建日志文件
	logFile, err := os.Create(filepath.Join(e.workDir, fmt.Sprintf("agent-%s.log", config.WorkerID)))
	if err != nil {
		return nil, fmt.Errorf("create agent log: %w", err)
	}
	if os.Getenv("E2E_INDEPENDENT_RCD") == "true" {
		rcAddr := fmt.Sprintf("127.0.0.1:%d", rcloneRCPort)
		password := uuid.NewString()
		daemon := exec.Command(rcloneBin, "rcd", "--rc-addr="+rcAddr, "--rc-user", "e2e", "--rc-pass", password,
			"--config", rcloneConfig, "--log-file", rcloneLog, "--rc-job-expire-duration", "1h")
		daemon.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		daemon.Stdout, daemon.Stderr = logFile, logFile
		daemon.Env = os.Environ()
		for key, value := range config.ExtraEnv {
			daemon.Env = append(daemon.Env, key+"="+value)
		}
		if config.RcloneBinary != "" {
			daemon.Env = append(daemon.Env, "DATAFLUX_E2E_RCD_PID_FILE="+filepath.Join(config.DataDir, "rcd.pid"))
		}
		if err := daemon.Start(); err != nil {
			_ = logFile.Close()
			return nil, fmt.Errorf("start independent rcd: %w", err)
		}
		e.daemons = append(e.daemons, daemon)
		// Each test Worker has its own daemon. Only the systemd MainPID lookup is simulated.
		mainPID := fmt.Sprintf("#!/bin/sh\necho %d\n", daemon.Process.Pid)
		if config.RcloneBinary != "" {
			// The fault proxy starts rclone as a child and publishes the PID it launched.
			mainPID = "#!/bin/sh\ncat \"$(dirname \"$0\")/../rcd.pid\"\n"
		}
		binDir := filepath.Join(config.DataDir, "bin")
		if err := os.MkdirAll(binDir, 0700); err != nil {
			_ = logFile.Close()
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(binDir, "systemctl"), []byte(mainPID), 0700); err != nil {
			_ = logFile.Close()
			return nil, err
		}
		cmd.Env = append(cmd.Env, "PATH="+binDir+":"+os.Getenv("PATH"))
		cmd.Args = append(cmd.Args, "--independent-rcd", "--supervise-rclone=false", "--node-uid", config.WorkerID,
			"--rc-user", "e2e", "--rc-pass", password)
	} else {
		cmd.Args = append(cmd.Args, "--supervise-rclone")
	}
	cmd.Stdout = logFile
	cmd.Stderr = logFile

	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("start agent: %w", err)
	}

	handle := &LocalAgentHandle{
		cmd:      cmd,
		logFile:  logFile,
		workerID: config.WorkerID,
	}
	e.agentHandles = append(e.agentHandles, handle)

	return handle, nil
}

func (e *LocalEnvironment) GetDatabaseURL() string {
	return e.config.DatabaseURL
}

func (e *LocalEnvironment) GetServerEndpoint() string {
	if e.serverHandle != nil {
		return e.serverHandle.endpoint
	}
	return fmt.Sprintf("http://localhost:%d", e.config.ServerPort)
}

func (e *LocalEnvironment) WaitForReady(ctx context.Context, timeout time.Duration) error {
	// 已经在 StartServer 中等待
	return nil
}

// LocalServerHandle 实现 ServerHandle 接口
type LocalServerHandle struct {
	cmd      *exec.Cmd
	logFile  *os.File
	endpoint string
}

func (h *LocalServerHandle) Stop(ctx context.Context) error {
	if h.cmd == nil || h.cmd.Process == nil {
		return nil
	}

	// 发送 SIGTERM
	if err := h.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}

	// 等待进程退出
	done := make(chan error, 1)
	go func() {
		done <- h.cmd.Wait()
	}()

	select {
	case <-ctx.Done():
		// 超时则强制杀死整个进程组（负 PID），连带回收子进程。
		killGroup(h.cmd.Process.Pid)
		_ = h.logFile.Close()
		return ctx.Err()
	case <-done:
		// 我们主动发了 SIGTERM，进程因信号退出的非零码属于预期，忽略。
		_ = h.logFile.Close()
		return nil
	}
}

func (h *LocalServerHandle) Restart(ctx context.Context) error {
	return fmt.Errorf("restart not implemented for local environment")
}

func (h *LocalServerHandle) GetPID() int {
	if h.cmd != nil && h.cmd.Process != nil {
		return h.cmd.Process.Pid
	}
	return 0
}

func (h *LocalServerHandle) GetLogs() ([]byte, error) {
	if h.logFile == nil {
		return nil, fmt.Errorf("log file not available")
	}

	content, err := os.ReadFile(h.logFile.Name())
	if err != nil {
		return nil, err
	}
	return content, nil
}

func (h *LocalServerHandle) GetEndpoint() string {
	return h.endpoint
}

// LocalAgentHandle 实现 AgentHandle 接口
type LocalAgentHandle struct {
	cmd      *exec.Cmd
	logFile  *os.File
	workerID string
}

func (h *LocalAgentHandle) Stop(ctx context.Context) error {
	if h.cmd == nil || h.cmd.Process == nil {
		return nil
	}

	if err := h.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}

	done := make(chan error, 1)
	go func() {
		done <- h.cmd.Wait()
	}()

	select {
	case <-ctx.Done():
		// 超时则强制杀死整个进程组（负 PID），连带回收 rclone 子进程。
		killGroup(h.cmd.Process.Pid)
		_ = h.logFile.Close()
		return ctx.Err()
	case <-done:
		// 我们主动发了 SIGTERM，进程因信号退出的非零码属于预期，忽略。
		_ = h.logFile.Close()
		return nil
	}
}

func (h *LocalAgentHandle) Restart(ctx context.Context) error {
	if os.Getenv("E2E_INDEPENDENT_RCD") != "true" {
		return fmt.Errorf("crash restart requires an independent rcd")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	old := h.cmd
	if err := old.Process.Kill(); err != nil {
		return err
	}
	_ = old.Wait() // SIGKILL bypasses graceful Agent shutdown.
	next := exec.Command(old.Path, old.Args[1:]...)
	next.Env, next.Dir, next.SysProcAttr = old.Env, old.Dir, old.SysProcAttr
	next.Stdout, next.Stderr = h.logFile, h.logFile
	if err := next.Start(); err != nil {
		return err
	}
	h.cmd = next
	return nil
}

func (h *LocalAgentHandle) GetWorkerID() string {
	return h.workerID
}

func (h *LocalAgentHandle) GetPID() int {
	if h.cmd != nil && h.cmd.Process != nil {
		return h.cmd.Process.Pid
	}
	return 0
}

func (h *LocalAgentHandle) GetLogs() ([]byte, error) {
	if h.logFile == nil {
		return nil, fmt.Errorf("log file not available")
	}

	content, err := os.ReadFile(h.logFile.Name())
	if err != nil {
		return nil, err
	}
	return content, nil
}
