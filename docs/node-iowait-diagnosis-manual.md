# 节点 CPU wait（iowait）排查手册

> 适用：物理机 / K8s 节点上监控显示 CPU wait（`node_cpu_seconds_total{mode="iowait"}` 或 `top` 的 `wa`）偏高。
> 原则：**先只读采集证据、按证据链定位，不在节点上改任何配置/进程**。所有命令均为只读；需要变更时另走变更流程。
> 首个实战案例：2026-12-21 `10-0-0-94`（见 §6）。

---

## 0. 一页速查

```
先在 5 分钟内做（dmesg 会回绕，先抓）
  1. vmstat / mpstat / PSI        → 确认是 iowait，排除内存/swap/CPU 打满
  2. iostat -xzmd                 → 排除本地盘
  3. D 状态进程 + /proc/PID/stack → 卡在哪个系统调用（本地盘 / FUSE / 网络 FS）
  4. mountinfo / crictl / unionfs → 映射到具体挂载和任务
  5. /proc/fs/sharedfs_*/<instance>/  → 远程 FS 自己的 IOPS/带宽/延迟桶
  6. dmesg + ping + ethtool/nstat → 交叉验证（内核告警、对端 RTT、网卡/丢包/重传）
再下结论：见 §5 判定表
```

**最容易踩的坑**：iowait 高 ≠ 本地盘慢。远程文件系统（NFS/SHAREDFS/FUSE）上同步等待 RPC 的线程同样进入 `io_schedule`，会计入 iowait。

---

## 1. 登录方式与输出干扰

实测可用（二级跳板）：

```bash
# 简化单行命令
ssh -p 8080 devops@jump.example.com \
  'ssh -o BatchMode=yes devops@10.0.0.94 "uptime; cat /proc/loadavg"'

# 复杂脚本：脚本从 stdin 传入，避免引号地狱
ssh -p 8080 devops@jump.example.com \
  'ssh -o BatchMode=yes devops@10.0.0.94 bash -s' <<'EOF'
uptime
vmstat 1 3
EOF
```

注意：

- 目标机允许 `devops` 免密 `sudo`（`sudo -n true` 返回 0）。`sudo` 仅用于只读命令。
- 登录时会打印很长一段系统信息 banner（CPU/内存/网卡/磁盘摘要），串在命令输出最前面，解析时忽略。
- 目标机是 K8s 节点，容器内进程从宿主机看 `/proc/<pid>/mountinfo` 能看到容器的挂载命名空间，可直接用。

---

## 2. 采集步骤

### 2.1 确认是 iowait，并先排除内存/CPU

```bash
uptime; cat /proc/loadavg
vmstat 1 3                              # r=可运行, b=不可中断(D)睡眠, wa=iowait
LC_ALL=C mpstat 1 5 | tail -5           # 整体；再用 -P ALL 1 2 看单核峰值
cat /proc/pressure/cpu /proc/pressure/io /proc/pressure/memory
grep -E 'MemTotal|MemAvailable|SwapTotal|SwapFree|Dirty|Writeback' /proc/meminfo
```

判读：

- `%iowait` 持续 >5%（大核机器）值得查；单核 20%+ 更直观。记录 5–8 秒的序列，不只看单点。
- `memory full` 接近 0、无 swap 使用、`MemAvailable` 充裕 → 排除内存回收/换页。
- `cpu some` 高、`runq` 长 → 另行查 CPU 争用（top 找进程），与 iowait 分开算。
- 注意 `mpstat` 列顺序：`%usr %nice %sys %iowait %irq %soft %steal %guest %gnice %idle`，别把 `%sys` 当成 `%iowait`。

### 2.2 排除本地块设备

```bash
iostat -xzmd 1 2            # 第二次输出是当前 1s 采样
```

判据：`%util`、`r_await/w_await`（ms）、`aqu-sz`。

- 设备 util 低（如 <30%）且 await 亚毫秒级 → 本地盘不是瓶颈，**继续往下追文件系统**。
- util 接近 100%、await 数 ms 以上、`aqu-sz` 排队 → 本地盘/RAID 问题，再查 `dmesg`/SMART/`pidstat -d`。

### 2.3 抓 D 状态进程与内核栈（定性关键）

```bash
ps -eo pid,ppid,user,stat,wchan:32,etime,comm --sort=-stat | awk '$4 ~ /^D/' | head -50

for p in $(ps -eo pid,stat --no-headers | awk '$2 ~ /^D/ {print $1}'); do
  echo "== pid=$p comm=$(cat /proc/$p/comm 2>/dev/null)"
  sudo cat /proc/$p/stack 2>/dev/null | head -15
done
```

判读：

| 栈顶特征 | 指向 |
|---|---|
| `blk_mq_*`、`ext4_*`、`submit_bio`、`xfs_*` | 本地块设备（或容器本地层） |
| `fuse_file_read_iter`、`fuse_simple_request`、`request_wait_answer` | FUSE 客户端（unionfs 等），需再追它下层的文件系统 |
| `sharedfs_ops_*`、`sharedfs_ec*` | SHAREDFS 内核客户端 |
| `nfs_*` | NFS 客户端 |

要点：

- D 状态进程数量会波动（几次采样间可从 1 跳到 40+），`vmstat` 的 `b` 列多采几轮再判断。
- 权限不足时 `/proc/$p/stack` 为空；用 `sudo`，且进程可能已退出，多抓几轮。

### 2.4 映射 FUSE / 容器 / 任务

```bash
mount | grep -E 'sharedfs|fuse|nfs'
grep -E ' sharedfs| fuse' /proc/self/mountinfo | cut -c1-260
lsmod | grep -iE 'sharedfs|fuse|nfs'

# FUSE 队列积压（sum 与 max）
sudo bash -c 'for f in /sys/fs/fuse/connections/*/waiting; do cat $f; done' | awk '{s+=$1;if($1>m)m=$1} END{print "waiting_sum="s,"max="m}'
ls /sys/fs/fuse/connections | wc -l

# 任务容器与进程
crictl ps | wc -l
crictl ps --state Running | awk 'NR>1{print $6}' | sort | uniq -c | sort -rn | head
ps -eo pid,stat,pcpu,comm,args | grep -E 'main.py|unionfs|python3' | grep -v grep | head -20

# 容器视角的挂载（宿主机 sudo cat /proc/<pid>/mountinfo 即容器命名空间）
for p in $(pgrep -f 'python3.8 main.py' | head -3); do
  echo "== pid=$p cwd=$(sudo readlink /proc/$p/cwd)"
  sudo cat /proc/$p/mountinfo | grep -E 'sharedfs|fuse|overlay' | cut -c1-230
done
```

判读：

- `unionfs`（COW 容器层）是 FUSE 守护进程，其 lower 分支落在远程 FS 上；FUSE `waiting` 队列升高只是把下层延迟放大成排队，**不能据此就说是 FUSE 的锅**，必须看下层 FS 的统计（§2.5）。
- 逻辑链示例：`容器进程读 /mnt/... → fuse.unionfs → lower 分支在 SHAREDFS → sharedfs_ec 内核模块`。

### 2.5 读远程文件系统客户端自己的统计（坐实的关键）

#### SHAREDFS

内核模块在 `/proc/fs/<module>/` 暴露每个挂载实例的统计目录，目录名形如 `<host>_<module>_<id>`：

```bash
ls /proc/fs/                                # sharedfs_ec / sharedfs_ec_lj / sharedfs_ec_cluster2 ...
ls /proc/fs/sharedfs_ec/
d=/proc/fs/sharedfs_ec/10-0-0-94_sharedfs_ec_000019722daad795

sudo cat $d/config        # cfg_file、cluster_addr、mnt_src_path、mnt_dest_path、enable_cache、read_ahead_kb
sudo cat $d/sla_info      # 读/写 IOPS、BPS、syscall 数、累计量、延迟桶、大小桶
sudo cat $d/qos_info      # 各路径配额/用量
```

- `config.cfg_file` 指向 `/etc/sharedfs/<ip>.conf`，文件内 `cluster_addr` 是这套集群的 MDS/OSD 地址，用来和被查明节点的 IP 对上号。
- `sla_info` 各列：`R_IOPS W_IOPS R_BPS W_BPS R_SYSCALLS W_SYSCALLS R_TOTAL W_TOTAL Path`；后面是**延迟桶**和**大小桶**两行一对的分布。
  - 桶单元格形如 `读ops/写ops -> 读bytes/写bytes`（如 `1.08k/365 -> 98.5M/18.7M` 表示该延迟桶内读 1080 ops、写 365 ops，对应字节数 98.5M/18.7M）。
  - **口径自校验**：把各延迟桶的第一个数（读 ops）相加，应 ≈ `R_IOPS`；把所有桶的读字节相加约等于 `R_BPS` 的量级。对得上说明桶确实是当前速率分布。例：`119 + 1.08k + 20 = 1219 ≈ R_IOPS 1217`。
- 对照同机多套集群：若 `sharedfs_ec_lj` 的读全在 100µs–1ms 桶，而 `sharedfs_ec` 的 90% 读在 10–100ms 桶，就能把问题锁定到**某一套集群**，而不是“所有远程盘都慢”。
- 某些文件（`client_info`、`osd_nodes`、`osd_state`、`mds_nodes`、`mds_state`）即使 root 也是 `Operation not permitted`，不要纠结。

#### 其他文件系统

- NFS：`mountstats`、`nfsstat -c`、`/proc/self/mountstats` 的 RPC 延迟。
- Ceph/CPFS 等：各自客户端统计（按对应内核模块的 proc/sysfs 位置）。

### 2.6 交叉验证：内核日志、网络

#### dmesg（先抓，环形缓冲区会回绕）

```bash
sudo dmesg -T | head -2                 # 当前缓冲区最早时间，判断覆盖了多久
sudo dmesg | wc -l
sudo dmesg -T | grep -iE 'sharedfs|fuse|nfs' | grep -v 'callbacks suppressed' | tail -60
sudo dmesg -T | grep -E 'elapsed:' | wc -l
sudo dmesg -T | grep -E 'elapsed:' | awk -F'[][]' '{print $2}' | cut -c1-13 | sort | uniq -c
sudo dmesg -T | grep -E 'unable to comm|timeout|retry|failed' | tail -20
```

判读：

- `sharedfs_ec: warn (_core_sync_loop ...): elapsed: 1000–2551 ms` 密集出现 = 客户端内部同步/元数据 RPC 出现 1–2.5 秒级停顿，是集群侧/链路慢的强证据。`N callbacks suppressed` 表示被限流，实际次数更多。
- `unable to comm with: sharedfs-mds|sharedfs-osd <节点名> [ID: ...]`，直接记录了不通的对端节点名。
- 噪声：`sharedfs_ops_rmdir ... ret: Path does not exist`、`failed to list dir, ret: Path does not exist` 是任务删除/清理产生的正常日志，不是故障。
- 用 module 前缀计数（如 `grep -oE 'sharedfs_ec[a-z0-9_]*'`）确认告警来自哪套集群。
- 本机没装 sysstat 历史（`/var/log/sysstat` 为空），只能现场采样。

#### 网络与网卡

```bash
# 对端 RTT 对比：同子网基线 vs 远程集群各节点
for ip in 10.0.1.1 10.0.2.1 10.0.2.2 10.0.2.5; do
  echo -n "$ip: "; ping -c 5 -q -W 1 $ip | tail -1
done
ip route get 10.0.2.1

# 实时吞吐（两次采样求差 / 间隔，别直接读累计值）
awk '/bond4:/{print $2,$10}' /proc/net/dev; sleep 2; awk '/bond4:/{print $2,$10}' /proc/net/dev  # rx tx bytes

# 丢包/环大小（累计值必须采样两次看增量！）
sudo ethtool -S ens7f0np0 | grep -E 'rx_out_of_buffer|rx_steer_missed_packets|rx_discards_phy|tx_discards_phy'
sudo ethtool -g ens7f0np0        # RX ring current 1024 vs max 8192 之类

# TCP 重传（两次采样看增量）
sudo ss -tin state established | grep -E 'retrans|rtt' | head -20
nstat -az | grep -E 'TcpRetransSegs|TcpExtTCPTimeouts'
```

判读：

- 从节点 shell ping：本子网/近端节点应 0.05–0.1ms；经网关到某些集群节点若 5–12ms 且 mdev 1–2ms，同时同机去其他集群是 0.07ms，说明不是本机网卡/路由，而是对端节点或链路慢。ICMP 也可能因对端 CPU 很忙而延迟，所以 ping 只能做旁证，需配合存储侧确认。
- 累计 `rx_out_of_buffer` 几千万看着吓人，但若 5 秒增量是 0 就不是当前原因；反之增量持续 >0 或 `rx_discards_phy` 增长，才是活跃丢包。
- RX ring 1024 偏小（最大 8192），是突发丢包风险项，可作为后续优化建议，不是当前结论依据。

---

## 3. 记录时的时间口径

- 所有速率/丢包/重传一定要写**采样窗口**（如“5 秒内增量 0”）。
- `ethtool -S`、`/proc/net/dev` 是开机以来累计，不要直接当现状。
- `mpstat` 要给平均值和单核峰值两个数。
- 记录采样时间点（节点时区通常 CST）。

---

## 4. 红线（只读约束）

排查阶段**禁止**：

- `systemctl restart/reload *`、`mount/umount`、`pkill/kill`、修改 `/proc/sys/*`、`sysctl -w`
- `ethtool -G/-L/-K`（改 ring/通道/offload）、`echo drop_caches`
- 执行会写配置的工具子命令（如 `pfsctl.py mount/reload/start`；其 `--help` 之外的操作先别碰）
- 任何写目标机磁盘的操作（包括为了省事落临时文件；需要快照就在内存里或直接输出）

可以做的：读 `/proc`、`/sys`、`dmesg`、`ethtool -S/-g`、`ss`、`ping`、`df`、`cat /proc/fs/...`，以及带 `sudo -n` 的只读查询。

---

## 5. 判定表

| 证据 | 结论 | 下一步 |
|---|---|---|
| iostat 设备 util 高 / await ms 级 | 本地盘/块设备瓶颈 | 查盘健康、RAID 重建、`pidstat -d` 找进程 |
| D 栈 `blk_mq_*`/`ext4_*` | 本地盘/本地文件系统 | 同上 |
| D 栈 `fuse_file_read_iter` 等 + FUSE waiting 高，但下层本地盘空闲 | FUSE 下层远程 FS 慢（或 FUSE 守护进程 CPU 满） | 看 §2.5 下层 FS 统计；看 FUSE 进程 CPU |
| 某套远程 FS 的 `sla_info`：R_BPS 上 GB/s 且延迟桶集中在 10–100ms；对照另一套集群是亚毫秒 | **远程 FS（该集群）读延迟瓶颈** | 查配置 `enable_cache=0`；看 dmesg；找存储团队 |
| 同时 `_core_sync_loop elapsed 1–2.5s`、`unable to comm`、对端节点 ping RTT 数 ms～十几 ms | 存储集群侧/链路慢（客户端只是受害者） | 给存储团队：集群 IP 列表、故障节点名和 ID、时间窗、SLA 数据 |
| bond RX 接近线速，或 `rx_out_of_buffer`/retrans 增量持续 >0 | 本机网卡/链路 | 看 ring/队列、交换机侧 |
| PSI memory full 高、swap 在用 | 内存回收牵连 IO | 查内存大户/KSM/缓存 |

**结论必须写清边界**：本机只读能证明“慢在哪一层/哪个集群”，不能证明“集群里是哪个 OSD 慢”；后者要存储侧在对应节点看 OSD/MDS 指标，或从其他健康节点做对照探测。

---

## 6. 实战案例：2026-12-21 `10-0-0-94`

背景：256 线程（2×EPYC 9554，128 物理核）、503 GiB 内存、40 个 任务节点。登录后 `uptime` 显示 load average 120–138。

### 采集结果

| 检查 | 结果 | 结论 |
|---|---|---|
| `mpstat` 8s | usr 17% / sys 4.6% / **iowait 10.3%** / idle 66%，单核 20–34% | 有 iowait，CPU 整体未饱和 |
| `vmstat` | r 45–83，b 34–46（波动） | 有 D 状态积压 |
| PSI | io full 17.8–19.7%，memory full 0 | IO 压力真实，非内存 |
| 内存 | 22% 用，无 swap | 排除内存 |
| `iostat` nvme0n1 | util 3–27%（均值），r_await 0.27ms，w_await 0.08–2ms | 本地盘不是瓶颈 |
| `iostat` sda/dm-0 | util 0.4% | 排除 |
| 任务 | `crictl ps` 107 个运行容器：mapping `generate_depth_gt`、`smooth_posing`、autolabel `recon4d-data-convert` 等 | 大量并行训练数据加工任务 |
| D 栈 | `wait_on_page_bit_common → fuse_file_read_iter`、`fuse_simple_request` | 卡在 FUSE 读 |
| 挂载 | `/mnt` = `fuse.unionfs`（36 个 unionfs 进程），lower 是 SHAREDFS；每任务另挂 `/mnt/artifacts`（`sharedfs_ec`） | 读路径：容器 → unionfs → SHAREDFS |
| SHAREDFS 挂载 | `sharedfs_ec`(10.0.2.1-6)：`/mnt/sharedfs/public-data`、`/mnt/sharedfs/training`；`sharedfs_ec_lj`(10.0.1.1-3)：`/mnt/sharedfs01-sz/public-data`；`sharedfs_ec_cluster2`(10.0.3.1-6)：`/mnt/sharedfs02/public-data` | 4 套挂载 |
| `sharedfs_ec` config | `enable_cache=0`，`read_ahead_kb=16384` | 无客户端 page cache，读直接走网络 |
| `sharedfs_ec` sla_info | `R_IOPS≈1217`、`R_BPS≈1.20 GB/s`；延迟桶：1–10ms 119、**10–100ms 1.08k（≈90%）**、100ms–1s 20；桶和 1219≈R_IOPS | **SHAREDFS 读延迟瓶颈** |
| 对照 `sharedfs_ec_lj` | 读主要落在 100µs–1ms 桶 | 只有 10.0.2.x 这套慢 |
| `bond4` 吞吐 | RX ~1.8 GB/s（~14 Gbps / 50 Gbps），TX ~50 MB/s | 未打满，负载形态是大量读 |
| `dmesg` | `sharedfs_ec (warn): _core_sync_loop elapsed 1000–2551 ms`，08:04–11:38 约 10,200 行（只来自 sharedfs_ec）；`unable to comm with sharedfs-mds sharedfs01-node32-stor [ID:3301]` ×5、`sharedfs-osd ... [ID:3304]` ×1 | 客户端内部 RPC 持续秒级停顿 |
| ping 对端 | 10.0.1.x 0.06–0.09ms；10.0.2.5 1.1ms；**10.0.2.1/2/3/4/6 为 6–11ms，mdev 1.5–2.6ms**；10.0.3.2/.3 7–8ms | 对端节点/链路慢 |
| FUSE | 32 连接，waiting 和 60–130（上限 128） | FUSE 排队是叠加结果 |
| 网卡 | RX ring 1024（最大 8192）；累计 `rx_out_of_buffer` 2.7e7/口；5s 增量 0；当前 TCP 重传 2/5s | 历史丢包，当前非主因 |
| 其它 | 4 个 `apt install` 各占 100% CPU（R 状态），与 iowait 无关 | 仅记录 |

### 结论与建议（当次）

1. 根因：任务并发读 SHAREDFS `sharedfs01`（10.0.2.x）训练数据，客户端 `enable_cache=0` 且集群侧读延迟 10–100ms（还有持续秒级 sync stall、少数节点通信失败）。
2. 存储侧排查 `10.0.2.1/2/3/4/6` 及 `sharedfs01-node32-stor` 的 OSD/MDS 负载与网络。
3. 本机侧候选优化（需变更窗口）：降低该节点并发任务、评估 `enable_cache=1`、RX ring 1024→4096/8192。
4. 本机 root 也读不到 `osd_state/mds_state`（EPERM），无法在客户端侧进一步定位具体 OSD。

### 上报存储团队的最小信息集

- 集群地址（`cluster_addr`）及对应 `/etc/sharedfs/<ip>.conf`
- 客户端主机、挂载点、SHAREDFS 实例目录名、`cfg_file`
- 时间窗（如 2026-12-21 08:04–11:38 CST）
- `sla_info` 的 R_IOPS/R_BPS/延迟桶（注明 `enable_cache=0`）
- `dmesg` 告警行数与样例，`unable to comm` 的节点名/ID
- 从客户端 ping 各节点的 RTT/抖动与正常集群对照
