package testenv

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// testBinaryNames 是本框架启动的进程可执行文件名。只有可执行文件名匹配
// 这些名字的进程才会在跑前清理时被杀，避免误伤同机上碰巧占用相同端口的
// 其它进程。rclone 由 agent fork，残留时同样占着测试端口。
var testBinaryNames = map[string]bool{
	"dataflux-server": true,
	"dataflux-agent":  true,
	"rclone":              true,
}

// reapStalePorts 清理上一轮可能残留的测试进程：若测试端口被占用，且占用者
// 确实是本框架的测试二进制，则发送 SIGKILL。崩溃 / 超时 / 被中断导致 TearDown
// 未执行时，这保证下一轮能干净启动。
//
// 实现只依赖 /proc，不调用外部命令（lsof/fuser 未必在所有环境可用）。
func reapStalePorts(ports []int) {
	want := make(map[int]bool, len(ports))
	for _, p := range ports {
		want[p] = true
	}

	killed := false
	for _, pid := range listeningPIDs(want) {
		if !testBinaryNames[processName(pid)] {
			continue // 不是我们的测试二进制，跳过，避免误杀
		}
		_ = syscall.Kill(pid, syscall.SIGKILL)
		killed = true
	}
	if killed {
		// 给内核一点时间释放端口，否则紧接着的 bind 仍可能 EADDRINUSE。
		time.Sleep(200 * time.Millisecond)
	}
}

// listeningPIDs 返回监听 want 中任一 TCP 端口的进程 PID。
func listeningPIDs(want map[int]bool) []int {
	inodes := listeningInodes(want)
	if len(inodes) == 0 {
		return nil
	}
	return pidsForSocketInodes(inodes)
}

// listeningInodes 解析 /proc/net/tcp{,6}，返回处于 LISTEN 状态且本地端口命中
// want 的 socket inode 集合。
func listeningInodes(want map[int]bool) map[string]bool {
	const tcpStateListen = "0A" // include/net/tcp_states.h: TCP_LISTEN
	inodes := make(map[string]bool)

	for _, path := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		lines := strings.Split(string(data), "\n")
		for _, line := range lines[1:] { // 跳过表头
			fields := strings.Fields(line)
			if len(fields) < 10 {
				continue
			}
			// fields[1] = local_address "HEXIP:HEXPORT"；fields[3] = st；fields[9] = inode
			if fields[3] != tcpStateListen {
				continue
			}
			localParts := strings.Split(fields[1], ":")
			if len(localParts) != 2 {
				continue
			}
			port, err := strconv.ParseInt(localParts[1], 16, 32)
			if err != nil {
				continue
			}
			if want[int(port)] {
				inodes[fields[9]] = true
			}
		}
	}
	return inodes
}

// pidsForSocketInodes 扫描 /proc/<pid>/fd，找出持有指定 socket inode 的进程。
func pidsForSocketInodes(inodes map[string]bool) []int {
	procEntries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}

	var pids []int
	for _, entry := range procEntries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue // 非 PID 目录
		}
		fdDir := filepath.Join("/proc", entry.Name(), "fd")
		fds, err := os.ReadDir(fdDir)
		if err != nil {
			continue // 进程已退出或无权限
		}
		for _, fd := range fds {
			link, err := os.Readlink(filepath.Join(fdDir, fd.Name()))
			if err != nil {
				continue
			}
			// socket fd 的 link 形如 "socket:[12345]"
			if strings.HasPrefix(link, "socket:[") && inodes[strings.TrimSuffix(strings.TrimPrefix(link, "socket:["), "]")] {
				pids = append(pids, pid)
				break
			}
		}
	}
	return pids
}

// killGroup 向 pid 所在进程组发送 SIGKILL（负 PID 表示整组），连带回收 fork
// 出的子进程。进程以 Setpgid=true 启动，其 PID 即进程组 ID。
func killGroup(pid int) {
	_ = syscall.Kill(-pid, syscall.SIGKILL)
}

// processName 返回 pid 的可执行文件名（/proc/<pid>/exe 的 basename）。
// 读取失败返回空串。
func processName(pid int) string {
	exe, err := os.Readlink(filepath.Join("/proc", strconv.Itoa(pid), "exe"))
	if err != nil {
		return ""
	}
	// 二进制被删除时 link 可能带 " (deleted)" 后缀。
	return filepath.Base(strings.TrimSuffix(exe, " (deleted)"))
}
