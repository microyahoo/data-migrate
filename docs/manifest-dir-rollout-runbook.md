# manifest_dir 上线与 worker_dir 本地化 Runbook

日期：2026-12-18　适用：`feat/manifest-dir-all-manifests`（308）+ 可选的 insights 产物清理（309）

目标状态：清单与 diff/insight 产物在 region 的 `manifest_dir`，`worker_dir` 在各 Worker 本地盘。
**`worker_dir` 本地化是本次上线的必做步骤，不是可选项。**

总顺序：

1. 测试环境 全流程演练 → 2. 生产按同一顺序：Agent → Server → 逐 region 配 `manifest_dir` → 逐节点本地化 `worker_dir` → 清理旧目录。

环境内部的先后不能颠倒：**Agent 必须先于 Server**；**`manifest_dir` 必须在 `worker_dir` 本地化之前**配置。

---

## 0. 准备

- [ ] 记录现状：`GET /api/regions` 的 `manifest_dir`（应为空）；每台 `grep -E 'worker_dir|state_dir' /etc/dataflux/agent.toml`，确认同 region 使用同一个共享路径、目录为 `dataflux-work` GID + setgid。
- [ ] 确认每个 region 有 `sftp_enabled=true` 的 filesystem remote，且 `mount_points` 覆盖将使用的清单根（跨 region 复制靠它读 producer 的清单）。
- [ ] 选定每个 region 的清单根与本地 worker_dir：
  - `manifest_dir`：挂载点下的独立子目录，如 `/mnt/nas/dataflux-manifests`；不能是挂载点本身，不能等于 `worker_dir`。
  - 本地 `worker_dir`：默认值 `<state_dir>/work` 即可（`state_dir` 默认 `/var/lib/dataflux-agent`，即 `/var/lib/dataflux-agent/work`）。只有 `state_dir` 所在磁盘放不下 staged 清单副本和 attempt 日志（可能上 GB）时，才换到数据盘（如 `/data/dataflux-agent/work`）。

## 1. 升级 Agent（全部升完再动 Server）

- [ ] Worker 列表「批量升级 Agent」：测试环境 可并发到 10，**prod 从并发 1 开始**，逐批确认后再放大。不支持远程升级的节点：
      `curl -fsSL https://downloads.example.com/dataflux-agent/agent/install-agent.sh | sudo bash`
- [ ] 不要带 `DATAFLUX_AGENT_UPGRADE_RCLONE=1`；rclone 升级单独安排。
- [ ] Agent 重启会打断在跑命令（rclone 传输不受影响）：该批节点先等在跑清单/diff 命令结束，或「禁止调度」后再升。
- [ ] 验收：Worker 版本全部一致；capabilities 含 `manifest_upload_fetch_v1`、`manifest_dir_v1`（309 合入则另有 `insight_dir_gc_v1`）。

## 2. 升级 Server

- [ ] 更新 Helm values 镜像 tag → 等 `dataflux-db` Job（含 000072 `region_configs`）成功 → Recreate 滚动。
- [ ] 验收：`/readyz` 200；Workers 全部重连；上传一个小 file_list 任务成功（此时仍写 `worker_dir`，属预期）。
- [ ] 上传必须等第 1 步全部完成：新 Server 没有内联切分回退，混跑期间上传会明确报「没有带 `manifest_upload_fetch_v1` 的 Worker」。

测试环境 观察 1–2 天无异常后，prod 在低峰窗口执行同样步骤。

## 3. 逐 region 配置 manifest_dir

每个 region 的前置：

1. 该 region 的 Agent **全部**已升级（混跑时 list-first / 扫描 / diff 可能选中老 Agent 而失败）；
2. SFTP 映射覆盖新目录；
3. 目录已建，且该 region **每台** Agent 都已挂载：
   ```bash
   install -d -m 2775 -g dataflux-work /mnt/nas/dataflux-manifests
   ```
4. 配置（Regions 页面或 API）：
   ```bash
   curl -X PUT "$BASE/api/regions/<REGION>" -H "Authorization: Bearer $TOKEN" \
     -H 'Content-Type: application/json' \
     -d '{"manifest_dir":"/mnt/nas/dataflux-manifests"}'
   ```

节奏：测试环境 先试点 1 个 region，验收后再推其余；prod 低峰逐 region，不要一次全开。

试点验收：

- [ ] 上传小 file_list：分片 `manifest_path` 在 `manifest_dir`，`worker_dir` 下没有新的 `sync-tasks/<task>/manifests`；
- [ ] list-first / 扫描 / diff 各跑一个小任务，`find <manifest_dir>/insight-tasks -maxdepth 3` 有产物；
- [ ] 跨 region 任务复制端能通过 SFTP 读到清单。

## 4. worker_dir 本地化（必做）

前置：所有 region 已配置 `manifest_dir`；所有 Agent 已升级；prod 建议在第 3 步稳定 1–2 周后执行。

逐节点操作：

1. [ ] 「禁止调度」，等该节点 ActiveShards 归零（在跑分片引用旧 worker_dir 下的 staged parts 和日志）。
2. [ ] 建本地目录并授权（legacy 单服务节点要保证其运行账号可写）；路径与下面 TOML 里的值一致：
   ```bash
   install -d -m 2775 -g dataflux-work /var/lib/dataflux-agent/work
   ```
3. [ ] 显式修改 `/etc/dataflux/agent.toml`（**不要直接删这一行**：缺省虽会退到 `<state_dir>/work`，但重装脚本会 backfill 成 `/var/lib/dataflux-work`，路径不可控）：
   ```toml
   worker_dir = "/var/lib/dataflux-agent/work"
   ```
   要用数据盘时把上面两处一起换成对应路径（如 `/data/dataflux-agent/work`）。`<state_dir>/work` 嵌在 `state_dir` 下，Agent 运行不受影响；只是别把同一个值通过 `DATAFLUX_AGENT_WORKER_DIR` 传给独立安装器（它的目录重叠校验会拒绝）。
4. [ ] `systemctl restart dataflux-agent`（rcd 不动），恢复调度。
5. [ ] 验证：跑一个上传或 list-first 任务，分片 `manifest_path` 在 `manifest_dir`，本机目录下出现 `staged-manifests` 与日志。

全部节点完成后进入收尾。

## 5. 收尾

- [ ] 确认旧共享 worker_dir 下没有在途任务引用（分片/shard 表中的路径），然后删除残留：
      `worker_dir/sync-tasks/*/manifests`、`worker_dir/insight-tasks/*`、`worker_dir/sync-tasks/*/staged-manifests`。
- [ ] **开启对账清理（默认关闭）**：确认所有 region 的 `manifest_dir` 配置无误、试点产物路径已验证后，再给 Server 加环境变量 `DATAFLUX_SERVER_MANIFEST_DIR_GC=true`（Helm values 的 Server env）。开启后每天执行一次：删已被 `manifest_version` 取代的清单版本；309 上线后同时按 7 天清理终态 job 的 `insight-tasks/<job>`。未开启前两处都只增不删。
- [ ] 验证开关：Server 成为主节点时会打一行日志——开启是 `manifest dir reconciliation enabled`（带 24h 间隔），未开启是 `manifest dir reconciliation disabled; set DATAFLUX_SERVER_MANIFEST_DIR_GC=true to enable`。
- [ ] **开启 Agent 侧 staged 副本清理（默认关闭）**：`worker_dir` 本地化后，跨 region 复制会在本机留下 `sync-tasks/*/staged-manifests` 副本且无人清理。给 Agent 设 `DATAFLUX_AGENT_STAGED_MANIFEST_GC=true` 后，每小时删除超过 attempt 日志保留期（默认 7 天）的副本；启动日志有 `agent staged manifest cleanup`（带 `enabled`）可确认。
- [ ] 把 `worker_dir` 的 systemd 或安装脚本层面不再引用旧共享路径（安装器对已有配置是「保留」，不会再写回旧路径）。

## 6. 回滚

- 配 `manifest_dir` 之前：Agent/Server 任意顺序回滚都安全，行为等同升级前。
- 配了 `manifest_dir` 之后：旧 Server 无法解码含非空 `manifest_dir` 的在途命令（protojson 严格解码）。回滚前先确认没有在途的 split / list-first / 扫描 / diff 命令。
- `worker_dir` 本地化之后：回滚 = 把 TOML 的 `worker_dir` 改回共享路径并重启；旧共享目录不可删除。
- 回滚期间不要继续推进后续节点的本地化。

## 7. 常见错误对照

| 现象 | 原因 | 处理 |
|---|---|---|
| 上传报「没有带 manifest_upload_fetch_v1 的 Worker」 | 该 region 还有老 Agent | 升完 Agent 再上传 |
| list-first / diff 报「does not support the region manifest_dir」 | manifest_dir 已配但选到老 Agent | 升级该 region 全部 Agent |
| 任务报「manifest root ... is not accessible on this Worker」 | 该 Worker 未挂载共享存储 | 补挂载后再重试 |
| 分片读不到清单（跨 region） | 缺覆盖 manifest_dir 的 SFTP 映射 | 配好映射后重试分片 |
| 本地化后同 region 任务找不到清单 | 本地化早于 manifest_dir 配置 | 回滚该节点 worker_dir，先配 manifest_dir |

## 8. 测试环境 / prod 差异速查

| | 测试环境 | prod |
|---|---|---|
| 节奏 | 全流程一次走完（含全部节点本地化） | Agent 批量并发 1 起；manifest_dir 低峰逐 region；worker_dir 本地化单独窗口 |
| 目标 | 验证流程与回滚 | 按上述顺序执行，全程监控 Worker 在线数与失败分片 |