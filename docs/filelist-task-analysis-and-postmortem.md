# 文件清单任务（file_list）分析流程与 worker OOM 复盘

> 代码基准：`refactor/unified-logging` @ `ac1822a`（基于 `development`，已包含 `e7b2c15` 等修复）。
> 生产对照：v0.5.2（`0da1c62`，2026-11-12）。
> 本文行号以当前 HEAD 为准，后续改动可能漂移。
>
> 本文回答两个问题：
> 1. 一个用户上传的“文件清单”任务，为什么最终在 Agent 侧变成了 2.7 万条 IncludeRule；
> 2. 这类任务如何把 worker 节点内存打满，以及下次如何按步骤定位。
>
> 后续设计：[2026-11-25-manifest-unification-design.md](2026-11-25-manifest-unification-design.md)。

---

## 0. 一页结论

1. 任务 `task_1795570445647996176`（`omd_roam_clips_filelist_round9`）是 **上传清单** 创建的
   `filter_type=file_list` 任务：370 万行、277 个分片。
2. Server 的 `streamManifestToShards` 把上传清单 **按 1MB 一批内联进分片**：
   `sh.Paths = batch`，**不落分片清单文件**（`manifest_path` 为空），也 **不标 `known_files`**。
   - 每分片约 13,403 条路径、`paths` JSON 约 1.07MB（实测）。
3. Agent 只有 `known_files=true` 时才走 `--files-from-raw`；否则对每条路径生成
   `/p` 与 `/p/**` 两条 IncludeRule（`includeRules`，未确认文件时 2N）。
   - 每个分片因此变成 **约 26,800 条规则、2.1MB 的 `rc sync/copy` 请求**。
4. IncludeRule 模式要求 rclone **遍历整个源目录树**（370 万文件）来做 glob 匹配；
   files-from 模式则设置 `NoTraverse`，只按清单查找。前者会持续填充目录项/元数据缓存，
   叠加每 worker 最多 6 个并发 job，节点内存被推满，内核 reclaim 停顿，worker 整体冻结
   10–16 分钟，被 Server 判离线。
5. **不是** “manifest_path 意外丢失导致的回退”——这是上传清单流程的当前设计：
   本地上传的临时文件只在 Server 本地，Worker 读不到，所以不会产生分片清单文件；
   只有远端清单（`source_fs`，lakeforge 那种）才会把 part 文件路径写进 `manifest_path`。
6. **file_list 的语义是“文件路径清单”**（`model/task.go:51`、前端校验文案），
   但执行层不信任上传内容（不做 stat 校验），按“可能是目录”保守处理，所以仍用递归
   IncludeRule（e2e `test/e2e/manifest_test.go:87` 明确断言）。这是语义与实现的缺口。
7. 当前分支已修复 Server 侧的全表轮询/全表对账/投影 40001；但 **file_list 的内联 +
   IncludeRule 行为、每 worker 并发上限、重试退避、`rc sync/copy params` 全量序列化
   仍然存在**。生产 v0.5.2 则连 Server 侧修复也没有。

---

## 1. 端到端数据流（代码级）

### 1.1 创建：上传清单

- 上传入口处理上传的清单文件，写入 `task.ManifestFileName`，然后调用
  `streamManifestToShards`（`internal/api/api.go:2575` 调用、`internal/api/api.go:3367` 实现）。
- `manifest_mode=true` 只表示“这个任务来自清单导入”，**不代表执行时会使用清单文件**；
  执行形态由 `shard.ManifestPath` / `shard.KnownFiles` 决定。
- 对照组（走清单文件执行的正常任务）：
  - `task_1795572924295665195` `lakeforge-migration-81-272-36476581`
    （completed；`manifest_source=火山云vepfs:/.../migration-lists/...txt`；
    producer=`dataflux-rcd-vepfscfs-0`；1874 分片，**1874/1874 有 `manifest_path`**）；
  - `task_1795543242917062188` `lakeforge-migration-81-272-3bfc0e63`
    （failed；同样的远端清单流程；producer=ve-2；1874/1874 有 `manifest_path`——它失败在别处，不是过滤模式）；
  - `task_1795543227856968988` `lakeforge-migration-82-275-c60988b7`
    （completed；`manifest_source=scan`；412/412 有 `manifest_path`）。
  - 注意：`lakeforge-migration-82-276-e9bcfaaf` 是 `filter_type=all`，**不是**清单任务，不能当对照。

### 1.2 两种清单来源：为什么 `action.GetManifestPath()` 对上传清单为空

| | 远端清单（remote manifest） | 本地上传（local upload） |
|---|---|---|
| 创建方式 | 传 `source_fs` 指向存储上的清单文件 | 传 `file` 上传清单 |
| 谁读清单 | Worker 读取并 split 成 part 文件 | **Server** 读临时文件并流式切分 |
| 分片怎么建 | Worker 发 `ManifestShardWritten`；Server 建分片并写 `ManifestPath = part path`（`api.go:3261`） | `streamManifestToShards` 直接 `sh.Paths = batch`（`api.go:3367/3421`），**不建 part 文件** |
| `shard.ManifestPath` | 有值 | 空 |
| Agent 行为 | `action.GetManifestPath() != ""` → stage 清单 → `FilesFromRaw` | 空 → 回落到 `includeRules` |

链路：

```
shard.ManifestPath
  → scheduler.go:1191 / :1268   ManifestPath: shard.ManifestPath
  → StartCopy.ManifestPath
  → executor.go:893             if action.GetManifestPath() != "" { filesFrom = staged }
```

本地上传没有 `ManifestPath` 的原因：

1. 上传的临时文件在 **Server pod 本地**（import 完成后由 `cleanupManifestTemp` 删除），
   Worker 读不到，无法作为共享清单文件下发；
2. 代码明确知道这一点：`list_first_copy` / `diff_precheck` 的本地清单会被直接拒绝，
   报错原文是 “local uploads cannot be consumed by the source Agent”；
3. 普通 `file_list` 上传没有拒绝，而是把路径内联进分片，于是 `ManifestPath` 为空。

> 可操作绕过：让上游调度系统把清单文件放到 Worker 能读的存储上（如 `火山云vepfs:/.../transfer_file_list.txt`），
> 创建时传 `source_fs` 而不是上传文件，就会走远端 split，分片带 `manifest_path`，
> Agent 直接 `FilesFromRaw`——即 lakeforge 的跑法，不需要改代码。

### 1.3 file_list 的语义与执行假设

**语义侧：`file_list` = 文件路径清单（应全为文件）**

- `internal/model/task.go:51`：`FilterFileList` syncs only the exact **file paths**；
- 前端校验（`web/src/pages/TaskCreatePage.tsx:693`）：`请粘贴至少一个文件路径`；
- `docs/diff-manifest.md`：file_list 的每个有效条目必须是 regular file。

**执行侧：不信任上传内容，按“可能混合”处理**

- `rcloneclient/client.go:449`：`Each entry may be a file or a directory; we don't know which`；
- `test/e2e/manifest_test.go:87` 明确断言：file_list 分片必须保持递归 IncludeRule，
  **不能**标成 `known_files`；
- 只有两类分片会带 `known_files=true`：扫描得到的根散文件（`api.go:4274`）、
  单文件源（`scheduler.go:1095` 的 `singleFile || shard.KnownFiles`）。

结论：类型定义是“文件”，但上传/内联路径不做 stat 校验，执行层无法确认，
于是退化成 2N 的递归 IncludeRule。**这是语义与实现的缺口，也是本次 2.7 万条规则的直接来源。**

### 1.4 切分片：内联路径，不落清单文件

`internal/api/api.go:3367 streamManifestToShards`：

- 批大小：`files_per_shard`（默认 `defaultFilesPerShard = 500_000`，`api.go:4407`），
  同时受 **`inlineBatchBytes()` = 1MB** 约束（`defaultMaxAgentInlineBatchBytes = 1 << 20`，
  `api.go:2160`）。
- 对 `file_list`：
  ```go
  sh.Paths = batch          // api.go:3421
  sh.TotalFiles = len(batch)
  ```
- **没有** 设置 `sh.ManifestPath`，**没有** 设置 `sh.KnownFiles`。
- 结果：每分片携带约 1MB 的内联路径；`manifest_path=''`、`known_files=false`。

### 1.5 调度：分片字段原样下发

- `internal/scheduler/scheduler.go` 组装 `StartCopy` 时带上
  `Paths`、`Dirs`、`ManifestPath`、`KnownFiles`（`scheduler.go:1191/1268`）。
- trace 字段：`internal/model/shard.go:87` 的 `KnownFiles` 文档写明
  “为 true 时 Worker 可以用 `--files-from-raw` 代替每路径一条 IncludeRule”。

### 1.6 Agent：三条执行分支

`internal/agent/executor.go`：

```go
// 分支 1：分片带清单文件（远端 split）
if action.GetManifestPath() != "" {            // executor.go:893
    available := e.ensureManifestAvailable(...)
    if action.GetManifestType() == "dir_list" { ... } else {
        filesFrom = available                  // → FilesFromRaw
    }
}

// 分支 2：known_files=true 的内联清单
if filesFrom == "" && action.GetKnownFiles() && !action.GetLinks() &&
   action.GetMinAge() == "" && len(dirs) == 0 && len(files) > 0 {   // :947 / :1112
    spill, cleanup, err := e.spillKnownFiles(action.GetSourceFs(), files)
    filesFrom = spill                          // → FilesFromRaw
    files = nil
}

// 分支 3：其余全部走 IncludeRule
```

- `spillKnownFiles`（`executor.go:824`）把确认过的普通文件写成临时文件，rclone 用
  `FilesFromRaw` 读取；`rcloneclient/client.go:257/361` 优先使用 `FilesFromRaw`。
- `Links` / `MinAge` 会禁用分支 2（rclone 不允许 files-from 与这些过滤共存；
  files-from 也选不到 `--links` 的虚拟条目）。
- 分支 3 的详细规则生成见 1.7。

### 1.7 includeRules 细节与规则语义

`internal/agent/rcloneclient/client.go:433`：

```go
func includeRules(fsRoot string, dirs, files []string, filterPrefix string, knownFiles bool) []string {
    switch {
    case len(dirs) > 0:                        // :435 目录清单
        for _, d := range dirs {
            dir := RelToFsRoot(fsRoot, d)      // 去掉源根前缀
            if dir == "" { continue }          // 等于根本身 → 丢弃
            if dir[len(dir)-1] != '/' { dir += "/" }
            rules = append(rules, dir+"**")    // :445 每条目录 1 条规则
        }
    case len(files) > 0:                       // :448 文件清单
        for _, f := range files {
            p := RelToFsRoot(fsRoot, f)        // 绝对路径 → 相对 transfer root
            if p == "" { continue }
            p = strings.TrimRight(p, "/")
            if p != "" && p[0] != '/' { p = "/" + p }   // 前导 / 锚定
            rules = append(rules, p)           // :474 精确匹配
            if !knownFiles {
                rules = append(rules, p+"/**") // :476 递归兜底 → 2N
            }
        }
    case filterPrefix != "":                   // :480（executor 传空串，实际不走）
        ...
    }
    return nil                                 // :485 空规则 = 不加 _filter
}
```

关键点：

1. **`RelToFsRoot`**（`client.go:493`）：剥掉 `srcFs` 前缀，使清单里的绝对路径变成相对
   transfer root 的路径；等于根本身的条目返回 `""` 被丢弃（避免变成“复制整棵树”）。
   不在 root 之下的路径会原样返回，变成永远匹配不到的静默规则。
2. **前导 `/`**：rclone 的过滤器路径相对 transfer root，`/` 锚定到根，防止从任意层级匹配。
3. **`/p`**：精确匹配该路径。
4. **`/p/**`**：`knownFiles=false` 时为“条目其实是目录”兜底；对真正的文件永远匹配不到，
   但每条仍要参与每个源条目的匹配——**规则数翻倍，匹配成本翻倍**。
5. **没有去重、没有转义 glob 元字符**：重复行会重复生成；文件名含 `[`、`]`、`*`、`?`、`{`、`}`
   时会被当成模式语法，而不是字面路径（`--files-from-raw` 没有这个问题）。
6. **空规则**：`files`/`dirs` 都为空时返回 `nil`，`AsyncCopy` 不设置 `_filter`，
   rclone 会复制整个源根——当前靠分片创建流程避免，但代码本身没有 fail-closed 保护。

请求形态（`client.go:257-262`、`:315`）：

- `IncludeRule` 与 `FilesFromRaw` **互斥**，只发一个；
- `MinAge` 可叠加在 IncludeRule 上（这也是 MinAge 时禁用 files-from 的原因）；
- `NoTraverse` 只在 `FilesFromRaw != ""` 时打开（`client.go:315`、`:398`），
  **IncludeRule 模式下 rclone 必须全树遍历**。

### 1.8 rclone 模式差异与成本

| | IncludeRule（file_list 内联） | FilesFromRaw（known_files / manifest） |
|---|---|---|
| 请求体 | 2N 条规则，2.1MB | 临时清单文件路径 |
| 源树遍历 | **全树遍历 + 逐条 glob** | `NoTraverse=true`，按清单定位 |
| 匹配复杂度 | O(源条目数 × 规则数) | O(清单条数) |
| 本次规模 | 13,403 路径 × 2 = 26,806 规则；源树 3,712,755 条目 | 13,403 次定位 |
| 内存/CPU | 规则编译 + 全树 listing + dentry/inode/page cache | 清单本身 |

`spillKnownFiles` 的注释（`executor.go:813`）已经写明动机：

> rclone evaluates inline paths as one IncludeRule per path and tests every source entry
> against every rule: an 80k-path shard over a 500k-entry root is tens of billions of glob
> matches and never reaches a transfer.

### 1.9 失败、重试与并发叠加

- Server 对失败分片立即回 `pending` 重试（无退避），最多 3 次。
- Worker 容量：`workers.max_shards`（本次生产为 6）；任务级
  `max_shards_per_worker`（feature 2、lakeforge 1、round9 1）**按任务叠加**。
- 因此同一 worker 可同时跑 6 个巨型 job；`rc_job_expire_duration` 默认为 5 分钟
  （`internal/agentconfig/config.go`），完成后的 job 还会短暂保留其 params。

---

## 2. 分析流程（可复用 playbook）

### Step 0：收集三份材料

1. Server 日志（结构化，含 `level=warn` 慢查询与 `database operation failed`）；
2. 生产库只读连接（worker / shard / attempt / task 状态）；
3. 出问题 worker 的 Agent 日志（`journalctl -u dataflux-agent` 或对应 pod 日志）。

### Step 1：Server 日志先分层

```bash
# 级别统计
grep -o 'level=[a-z]*' server.log | sort | uniq -c

# 错误聚类（去掉 hash/uuid 后）
grep 'level=error' server.log | sed -E 's/[0-9a-f]{16,}/<HASH>/g' | cut -c1-200 | sort | uniq -c | sort -rn

# 掉线事件
grep -E 'marked .* shard\(s\) unknown|heartbeat stale' server.log
```

本次得到：

- `warn` = 慢查询 + `auth failed`；`error` = 投影 40001 + collector 失败；
- 3 小时内 19 次 worker 掉线，09:49–09:54 七台全掉；
- `scheduler: recovering N unknown shard(s)` 每 10 秒一次（掉线善后）。

### Step 2：数据库看现场

```sql
-- worker 状态
SELECT status, connection_state, health_state, count(*), max(last_seen)
FROM workers WHERE deleted_at IS NULL GROUP BY 1,2,3;

-- 分片队列与失败
SELECT status, count(*) FROM shards
WHERE task_id = '<task_id>' GROUP BY 1;

-- 失败原因分布（近 12h）
SELECT error_detail->>'technical_message' tm, count(*)
FROM shard_attempts
WHERE created_at > now() - interval '12 hour' AND status='failed'
GROUP BY 1 ORDER BY 2 DESC LIMIT 20;

-- 任务清单属性：是否真在用清单文件
SELECT id, name, filter_type, manifest_mode, manifest_source,
       manifest_file_name, manifest_lines, manifest_shards, manifest_state,
       manifest_producer_worker_id, files_per_shard
FROM tasks WHERE id = '<task_id>';

-- 分片的路径规模与过滤模式
SELECT count(*) shards,
       round(avg(jsonb_array_length(paths::jsonb))) avg_paths,
       round(avg(length(paths))) avg_paths_bytes,
       count(*) FILTER (WHERE known_files) known,
       count(*) FILTER (WHERE coalesce(manifest_path,'')<>'') has_manifest
FROM shards WHERE task_id = '<task_id>';
```

判读要点：

- `known_files=false` + `manifest_path=''` → 一定会走 IncludeRule；
- `avg_paths` 上万、`avg_paths_bytes` 接近 1MB → 内联批已顶到 `inlineBatchBytes`；
- `manifest_source` 为空 + `manifest_producer_worker_id` 为空 → 上传清单，不会产生分片清单文件。

### Step 3：区分“数据库慢”还是“Server 读不动”

```sql
SELECT pid, state, wait_event_type, wait_event,
       (now()-query_start)::text AS age, left(query,80)
FROM pg_stat_activity
WHERE datname='dataflux' AND state='active' ORDER BY query_start;
```

- 若大量查询停在 `ClientWrite`（PG 已算完、等客户端读），而单独 `EXPLAIN ANALYZE`
  同一条语句仅几十微秒 → **客户端进程被 CPU/GC/网络拖住**，不是 PG 慢。
- 配合慢查询指纹反查语句（见附录 A）。

### Step 4：从 Agent 日志定位到具体任务

Agent 的 `rc sync/copy params` 可能很大（本次单条 2.1MB），journald 会拆成多行。
按“带内部时间戳的行”切分日志条目，再从条目里抓 `srcFs` / `dstFs` 和过滤键：

```python
import re, json
from collections import Counter

start = re.compile(r'dataflux-agent\[\d+\]: (\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}) ')
entries, cur = [], None
for line in open('agent.log', errors='replace').read().split('\n'):
    if start.search(line):
        if cur is not None: entries.append(cur)
        cur = line
    elif cur is not None:
        cur += '\n' + line
if cur: entries.append(cur)

src = re.compile(r'"srcFs":"((?:[^"\\]|\\.)*)"')
dst = re.compile(r'"dstFs":"((?:[^"\\]|\\.)*)"')
agg = Counter()
for e in entries:
    if 'rc sync/copy params: {' not in e:
        continue
    ms, md = src.search(e), dst.search(e)
    s = ms.group(1)[:60] if ms else '?'
    d = md.group(1)[:60] if md else '?'
    kind = 'IncludeRule' if '"IncludeRule"' in e else (
           'FilesFromRaw' if '"FilesFromRaw"' in e else 'none')
    agg[(kind, s, d, len(e) > 100_000)] += 1

for k, v in agg.most_common(20):
    print(v, k)
```

判读：

- 大条目（>100KB）且 `IncludeRule` → 正在被 2N 规则拖垮的任务；
- 同一台 worker 上其它任务若显示 `FilesFromRaw` → 说明 files-from 通道本身正常，
  问题在该任务的分片属性。

### Step 5：确认过滤模式与规则数

- 从 DB 看 `known_files` / `manifest_path`（Step 2）；
- 从 Agent 日志看 `_filter` 是 `IncludeRule` 还是 `FilesFromRaw`，并数数组长度；
  单条 params 的大小约 `2 × N × 路径平均长度`；
- 结合 `includeRules`（`rcloneclient/client.go:433`）确认 2N 展开；
- 如条件允许，在 worker 上用 `-vv` 看 rclone 日志：
  `Excluded (Path Filter)` 会按“源条目 × 规则”逐条打印，可以直接量出规模；
  `rclone rc core/stats` 的 `excluded`/`checks` 计数也可作为辅助证据。

### Step 6：计算真实并发

```sql
SELECT id, max_shards, active_shards FROM workers WHERE id = '<worker>';
SELECT id, name, max_shards_per_worker FROM tasks WHERE status='running';
```

- worker 容量 = `max_shards`；任务级 `max_shards_per_worker` 是 **每任务** 上限，
  多个任务可以叠加到 worker 总容量；
- 用日志中 `start_copy` 与终态事件对每个 `command_id` 求交，做一次扫描线，
  可得到实际并发峰值（本次为 6，与 `max_shards=6` 一致）：

```python
import re, datetime
pat = re.compile(r'dataflux-agent\[\d+\]: (\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}) (.*)')
start, end = {}, {}
cmd = re.compile(r'command_id=([0-9a-f-]{36})')
for line in open('agent.log', errors='replace'):
    m = pat.search(line)
    if not m:            # journald 拆出的续行，跳过
        continue
    ts = datetime.datetime.strptime(m.group(1), '%Y/%m/%d %H:%M:%S')
    msg = m.group(2)
    c = cmd.search(msg)
    if not c:
        continue
    if 'rclone copy starting command' in msg or 'rclone copy accepted command' in msg:
        start.setdefault(c.group(1), ts)
    elif ('rclone job failed command' in msg or 'rclone job succeeded command' in msg
          or 'rclone job canceled command' in msg or 'rclone copy start failed command' in msg):
        end.setdefault(c.group(1), ts)

events = []
for cid, s in start.items():
    e = end.get(cid)
    if e is not None:
        events.append((s, 1)); events.append((e, -1))
events.sort()
cur = peak = 0
for ts, d in events:
    cur += d
    peak = max(peak, cur)
print('peak concurrent commands =', peak)
durs = sorted((end[c] - s).total_seconds() for c, s in start.items() if c in end)
if durs:
    at = lambda q: durs[min(int(len(durs) * q), len(durs) - 1)]
    print('duration p50/p90/p99/max =', at(.5), at(.9), at(.99), durs[-1])
```

### Step 7：内存归因

在 worker 节点上：

```bash
free -m
cat /proc/meminfo | grep -E 'MemAvailable|SReclaimable|Dentry|Inactive'
slabtop -o | head
ps -eo pid,rss,vsz,etime,cmd --sort=-rss | head
rclone rc core/memstats --rc-addr=127.0.0.1:5572 --rc-user=... --rc-pass=...
rclone rc job/list    --rc-addr=127.0.0.1:5572 --rc-user=... --rc-pass=...
dmesg -T | grep -iE 'oom|killed process|reclaim|stall'
```

判读：

- rclone RSS 高 + `Dentry/SReclaimable` 高 → 全树遍历产生的缓存；
- 容器有 2Gi 限制时可能出现 rclone 被 OOMKill（Agent 会重启 supervise 的 rclone，
  Agent PID 不变，但 supervisor 日志会出现 restart）；
- 若 Agent PID 长时间不变、只有定时器/日志延迟 → 更像节点级 reclaim 停顿。

### Step 8：对照实验（最干净的因果验证）

在测试环境用同一个 13k 路径的分片，分别以：

1. `known_files=false`（当前 file_list 行为，IncludeRule）；
2. `known_files=true`（files-from-raw，`NoTraverse`）；

跑一次，记录 rclone RSS、`Dentry/SReclaimable`、耗时。预期第 2 种的内存与耗时低一个量级。

### Step 9：产出结论

结论至少包含：触发任务、过滤模式、每分片规模、每 worker 并发、节点内存曲线、
Server 侧是否叠加、修复项与验证方法。

---

## 3. 本次复盘（按 playbook 得到的事实）

### 3.1 任务

| 字段 | 值 |
|---|---|
| task | `task_1795570445647996176`（`omd_roam_clips_filelist_round9`） |
| 清单 | `transfer_file_list.txt`，3,712,755 行 |
| 分片 | 277；avg paths/shard = 13,403；paths JSON ≈ 1.07MB/shard |
| 过滤 | `filter_type=file_list`、`manifest_mode=true` |
| 清单文件 | `manifest_path=''`（277/277），`manifest_producer_worker_id=''` |
| 已知文件 | `known_files=false`（277/277） |
| Agent 请求 | IncludeRule ≈ 26,800 条/分片，约 2.1MB |

对照（远端清单流程，分片带 `manifest_path`、走 `FilesFromRaw`）：

- `task_1795572924295665195` `lakeforge-migration-81-272-36476581`（completed，1874/1874）；
- `task_1795543242917062188` `lakeforge-migration-81-272-3bfc0e63`（failed，1874/1874；
  失败原因不是过滤模式）；
- `task_1795543227856968988` `lakeforge-migration-82-275-c60988b7`（completed，412/412，
  `manifest_source=scan`）。

同 worker 其它清单任务日志里也是 `FilesFromRaw`。

### 3.2 Worker（ve-2）

- Agent 日志 2.5GB/2 天；`rc sync/copy params` 1,744 次，其中 **1,154 次属于本任务**，
  每条 2.1MB，合计 **2.44GB**。
- 并发峰值 6（`max_shards=6`）；长 job p90 约 764 秒。
- 冻结记录：内部日志空洞 744s / 755s / 968s；watchdog `send_idle` 最高 15m9s；
  journald 写入延迟最大 1539s；rclone RC 超时为 `context deadline exceeded`，
  没有 `connection refused`，没有 supervisor 重启记录（Agent PID 两天未变）。

### 3.3 Server / DB 叠加因素

- Server 每 3 秒 `ListTasks`（`bcd38f82d52e78c7`，5,338 次/3h，1–4s），每次拉取
  `tasks` 全表 11,908 行（`filter_paths` 合计 254MB）；每 30 秒对全表任务做
  `ReconcileTaskShardCounters`（历史累计 `tasks.n_tup_upd` 5.41 亿）。
- `pg_stat_activity` 显示查询停在 `ClientWrite`，同语句 `EXPLAIN` 0.034ms → 不是 PG 慢。
- 生产 pod 资源：limits 500m CPU / 512Mi（`deploy/k8s/03-dataflux.yaml:200-201`）。

### 3.4 根因链

```
file_list 上传
  → streamManifestToShards 按 1MB 内联切分（known_files=false / manifest_path=''）
  → Agent IncludeRule 2N（约 2.7 万条/分片）+ 2.1MB params
  → rclone 全树遍历 370 万条目（files-from 模式会 NoTraverse）
  → 每 worker 6 并发 × 多任务叠加
  → 节点内存（rclone 堆 + dentry/inode/page cache）打满 → reclaim 停顿
  → Agent 心跳/定时器/日志全部延迟 10–16 分钟
  → Server keepalive 判 disconnected → 分片 unknown → 立即重试 → 再冻结
  → 外部调度系统每小时再开一轮，Server 侧全表轮询叠加 → 持续恶化
```

---

## 4. 当前代码修复状态

| 问题 | 当前分支 | 生产 v0.5.2 |
|---|---|---|
| 广播全表 `ListTasks`（254MB） | 已修：`FilteredTaskSummaries(status=running/canceling)`，`api.go:4825` | 存在 |
| 每 30s 全表 reconcile | 已修：只对非终态任务，`scheduler.go:2391/2424` | 存在 |
| 投影 `scheduler_leases FOR UPDATE` 40001 | 已修：独立 Read Committed 锁事务 + 重试 | 存在 |
| `rc sync/copy params` 全量日志 | 降为 Debug，但 `json.Marshal` 仍无条件执行 | info 级全量 |
| file_list 内联 + IncludeRule 2N | **未变**：`api.go:3421`、`rcloneclient/client.go:433` | 相同 |
| 每 worker 并发上限 | **未变**：worker `max_shards` × 任务级叠加 | 相同（本次 6） |
| 分片重试退避 / 任务级熔断 | **未实现** | 未实现 |
| 部署资源 500m/512Mi | **未调整** | 相同 |

---

## 5. 修复建议

### P0（止血）

1. 暂停/取消上游调度系统的 hourly filelist 轮次；目标端（深圳万国）配额与非空目录 listing
   同时修复，否则跑一次卡一批 worker。
2. 降低 worker 并发：`max_shards` 6 → 2–3；或给 Agent 增加“全局并发 copy 上限”
   （当前是每任务上限叠加）。
3. 给 rclone/Agent 加 cgroup 内存上限（k8s limits 或 systemd `MemoryMax`），
   宁可 OOM 单个 worker，也不要整机 reclaim。
4. 清理节点日志/确认 `/var/log/journal` 容量；v0.5.2 的 params 日志一天 1.2GB/worker。

### P1（根治 file_list 路径）

5. **文件清单走 files-from**：上传时若确认清单全是文件（UI 选“文件清单”，或内容校验），
   分片标 `KnownFiles=true`，Agent 走 `spillKnownFiles` + `--files-from-raw`。
   - 需要更新 `test/e2e/manifest_test.go:88` 的断言，区分“文件清单”和“可含目录的路径清单”。
6. **或落分片清单文件**：上传切分时同时写清单分片（part 文件）并回填 `manifest_path`，
   复用 lakeforge 的 manifest 分支。
7. **硬上限**：单分片路径数/规则数超过阈值（如 5,000）时拒绝内联，强制走 5/6。
8. `rc sync/copy params`：仅在 Debug 时 marshal，且只输出
   `files=N dirs=N filter=include|files-from` + 前 3 条样例。

### P2（健壮性）

9. 分片重试加指数退避 + 任务级熔断（同类基础设施错误导致 >N% 分片失败自动暂停）。
10. Agent start_copy 超时后 `job/list` + `job/stop`，回收孤儿 job。
11. 补告警：worker 离线、节点内存/ `Dentry`、rclone RSS、单 worker 日志量、
    `dataflux_database_operation_duration_seconds` P99、`ClientWrite` 比例。

---

## 附录 A：Server 日志 SQL 指纹（本次事故）

`sha256(SQL 原文)[:16]`：

| 指纹 | 语句 |
|---|---|
| `bcd38f82d52e78c7` | `ListTasks`（Select 全列含 filter_paths） |
| `7e44fd939df9b5d6` | `ListPendingShards` 的 `WITH bounded AS MATERIALIZED ...` |
| `c74926c2004defe5` | `SELECT expires_at>clock_timestamp() FROM scheduler_leases ... FOR UPDATE` |
| `f1637623fd0a8586` | 运行中任务的分片全量查询 |

## 附录 B：可直接复用的命令

```bash
# 1. Server：慢查询/掉线
grep -o 'level=[a-z]*' server.log | sort | uniq -c
grep 'operation slow' server.log | sed -E 's/.*sql_fingerprint="([^"]*)".*/\1/' | sort | uniq -c | sort -rn
grep -E 'marked .* shard\(s\) unknown|heartbeat stale' server.log

# 2. DB：任务清单属性与分片规模
psql "$DM_DSN" -c "SELECT ... FROM tasks WHERE id='<task>';"
psql "$DM_DSN" -c "SELECT count(*), avg(jsonb_array_length(paths::jsonb)), avg(length(paths)),
                          count(*) FILTER (WHERE known_files),
                          count(*) FILTER (WHERE coalesce(manifest_path,'')<>'')
                   FROM shards WHERE task_id='<task>';"

# 3. Agent：按 src/dst 分类 copy params
#    见第 2 节 Step 4 的 Python 片段

# 4. 节点内存/遍历证据
free -m; slabtop -o | head; rclone rc core/memstats ...; rclone rc job/list ...
```

## 附录 C：日志样本（脱敏）

```
# Server（v0.5.2）
database operation slow level=warn pool="business" operation="select" duration_ms=1979.870
  sql_fingerprint="bcd38f82d52e78c7"
agentserver: marked 3 shard(s) unknown after worker dataflux-rcd-vepfscfs-2 disconnected

# Agent（v0.5.2）
rc sync/copy params: {"_async":true,"_config":{"Checkers":8,...,"Transfers":4},
  "_filter":{"IncludeRule":["/havp/.../a.pkl","/havp/.../a.pkl/**", ... ]}, "srcFs":"/sharedfs/share/trajcaching_v3/record/", "dstFs":"深圳万国:/mnt/sharedfs02/..."}
Agent control stream watchdog triggered: send_idle=15m9s heartbeat_idle=15m38s inbound_idle=15m29s; reconnecting
```

## 附录 D：待确认

1. 收到 OOM 报告的节点是 k8s（2Gi 限制）还是 systemd/裸机（无限制）——决定是容器 OOM 还是节点级 reclaim；
2. `ve-3` 自 09:52 起无事件游标，需节点/ Agent 日志确认是进程死亡还是节点失联；
3. 上游调度系统上传清单是否可保证“全为文件”（决定能否安全设置 `KnownFiles=true`）；
4. 是否需要同时把 `inlineBatchBytes` 从 1MB 下调，作为第二道保险。