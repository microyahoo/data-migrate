package e2e

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// preflight 在搭建拓扑前检查所有本地依赖是否就绪。E2E 依赖较多（PostgreSQL、
// go 工具链、以及 worker 间 SFTP 免密），缺任何一个都会让测试跑到
// 半路才神秘失败。这里逐项检查，把缺失项一次性汇总报出，让使用者立刻知道
// 该补什么，而不是对着一堆下游报错猜。
//
// 返回的 error 已包含所有缺失项的说明；调用方据此直接终止。
func preflight(pgDSN string, sftp sftpConfig) error {
	var problems []string

	// 1. go 工具链（buildBinary 需要）
	if _, err := exec.LookPath("go"); err != nil {
		problems = append(problems, "- go 工具链不在 PATH（编译 server/agent 二进制需要）")
	}

	// 注意：rclone 不再要求本地预装——测试会自动下载与 CI/生产同版本的 rclone
	//（见 testenv.ensureRclone），因此这里不检查。

	// 2. PostgreSQL 可连
	if err := checkPostgres(pgDSN); err != nil {
		problems = append(problems, fmt.Sprintf("- 无法连接 PostgreSQL：%v\n  （启动本地依赖：docker compose up -d postgres，或设置 DATAFLUX_PG_DSN）", err))
	}

	// 3. SFTP 免密连通（跨 region 传输经 SFTP）
	if err := checkSFTP(sftp); err != nil {
		problems = append(problems, fmt.Sprintf("- SFTP 免密不通（%s@%s:%s key=%s）：%v\n  （需要目标主机允许该用户用此 key 免密登录；可用 E2E_SFTP_* 环境变量覆盖）",
			sftp.user, sftp.host, sftp.port, sftp.keyFile, err))
	}

	if len(problems) > 0 {
		return fmt.Errorf("E2E 依赖未就绪，请先修复以下问题：\n%s", strings.Join(problems, "\n"))
	}
	return nil
}

func checkPostgres(dsn string) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return db.PingContext(ctx)
}

// checkSFTP 用 ssh 做一次最小的免密握手（BatchMode 禁止交互，连不上立即失败）。
func checkSFTP(sftp sftpConfig) error {
	if _, err := exec.LookPath("ssh"); err != nil {
		return fmt.Errorf("ssh 不在 PATH")
	}
	if _, err := os.Stat(sftp.keyFile); err != nil {
		return fmt.Errorf("私钥不存在：%s", sftp.keyFile)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, "ssh",
		"-i", sftp.keyFile,
		"-p", sftp.port,
		"-o", "BatchMode=yes",
		"-o", "StrictHostKeyChecking=no",
		"-o", "ConnectTimeout=5",
		fmt.Sprintf("%s@%s", sftp.user, sftp.host),
		"true",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		msg := strings.TrimSpace(string(out))
		if msg == "" {
			msg = err.Error()
		}
		return fmt.Errorf("%s", msg)
	}
	return nil
}
