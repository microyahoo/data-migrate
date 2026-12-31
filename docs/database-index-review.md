# PostgreSQL 查询与索引核查

核查范围：迁移 000001–000043 定义、`internal/store` 的 PostgreSQL SQL、
`internal/api/business_*metrics.go` 的查询，以及迁移中的触发器和投影函数。
共 32 张现存业务表；`schema_migrations` 是迁移器管理表，`conflicts` 已在
000029 删除。Agent SQLite 不属于本次 PostgreSQL 结构变更范围。

000044–000055 共 12 个索引，涉及 6 张表。其中 000044/000045 沿用 development
已经合入的迁移和索引名，本分支在其后补齐 000046–000055 的 10 个索引，
不重复创建相同定义的索引。不修改列类型、业务约束、
数据保留时间、分区方式或业务 SQL，不删除已有索引。新增索引会增加磁盘
占用和写入维护成本，是否进一步合并旧索引应根据生产使用统计单独决定。

## 本次补齐的索引

- `shard_events`：000045 建立 `shard_events_command_lookup_idx`，定义为
  `(command_id, event_type, received_at DESC) WHERE command_id IS NOT NULL`。
  对应 `GetAgentCommandOutcome` 的最新结果查询，以及 `DeleteShardsByTask`
  的命令事件清理和 `agent_commands` 删除时的外键检查。相较于只覆盖
  `event_type='command_result'` 的部分索引，本索引覆盖所有非空命令引用，
  不会遗漏其他事件类型；代价是可能比只索引结果事件占用更多空间。
  不把 JSONB `payload` 放入索引，避免大字段膨胀和索引项大小限制。
- `shard_events`：000055 按结构化错误谓词建立
  `(attempt_id, received_at DESC, event_id DESC)` 部分索引。
  谓词与 `ListTaskErrorEvents` 完全一致，避免每次查询错误历史都读取该
  attempt 的所有进度事件并逐条检查 JSON。多 attempt 的任务级查询仍可能
  需要合并排序，本索引不承诺消除该查询的所有排序。
- `shards`：000046 为非空 `attempt_id` 建索引，覆盖
  `applyDurableEvent`、`FailUndeliverableCommand`、`AcceptSnapshot` 等按
  attempt 更新分片的路径。`attempt_id` 没有对应外键或唯一约束，
  本次不额外改变其业务约束。
- `shards`：000052 建 `worker_id` 活动状态部分索引，覆盖
  `CountActiveShardsByWorker`、`MarkActiveShardsUnknown`。
  已有 `(task_id, worker_id)` 活动索引的首列是任务，不能替代 Worker
  维度的定位。
- `shards`：000044 建 `shards_task_id_id_idx (task_id, id)`，覆盖任务详情分片分页和
  `businessCollector` 的 `id > cursor ORDER BY id LIMIT 1000`。
  已有任务索引缺少分页排序键；状态、Worker、路径搜索附加条件仍可能
  产生过滤，`ILIKE '%text%'` 不会因此变成 B-tree 范围查找。
- `agent_commands`：000047 为非空 `attempt_id` 建索引，覆盖
  `HasActiveStopCommand`、任务删除和 `shard_attempts` 的外键检查。
  原有非终态索引仅覆盖部分状态且以 Worker 开头，不能覆盖已完成命令
  按 attempt 清理的路径。
- `result_sessions`：000048 为非空 `command_id` 建索引，覆盖任务结果
  清理和命令外键检查；000049 建 `(worker_id, status, created_at)`，覆盖
  `ListResultResumes` 的 Worker 重连恢复及 Worker 引用检查；000050 建
  `expires_at`，对应 `CleanupExpiredResults` 的纯时间过期条件。
  原有 `(status, expires_at)` 索引缺少本次清理查询所需的时间前导列。
- `observation_executions`：000051 建
  `(task_id, started_at DESC NULLS LAST, execution_id DESC)`，覆盖
  `ListTaskRuns` 的任务执行历史。已有活动任务唯一索引不包含结束的执行。
  `COUNT(*) OVER ()` 仍然需要计数该任务的全部历史，不是 O(1) 查询。
- `tasks`：000053 建待执行状态的 `(priority DESC, created_at ASC)`
  部分索引，覆盖 `ListPendingTasks`；000054 建 `schedule<>''` 的
  `created_at` 部分索引，覆盖 `ListScheduledTasks`。调度轮询不再必须
  从所有历史任务中过滤待运行任务或周期任务。

## 逐表核查后保持不变的项

- `shard_attempts`：主键、`(shard_id, attempt_number)` 唯一索引、
  Worker/状态索引和活动 attempt 部分索引已覆盖定位、重试历史和活动集合。
  本次没有再为同一个活动集合添加只改变排序键的索引。
- `workers`：主键和可见 Worker 部分索引覆盖查找及有序查询。
  Worker 管理使用软删除，库存级集合查询没有新增泛化复合索引。
- `worker_pools`、`worker_pool_members`：ID/代码唯一索引、成员主键和
  `pool_id` 索引已覆盖查找、成员替换和外键检查。
- `remotes`、`custom_regions`：主键和名称/代码唯一索引覆盖点查。
  库存排序没有生产规模或慢查询证据，不为小集合额外建立排序索引。
- `diff_manifest_tasks`：已有主键、创建时间、Owner/创建时间和父任务索引。
  全量读取后在应用侧筛选的问题不能仅靠增加索引解决，需另行调整查询接口。
- `audit_logs`：当前 Store 只追加日志，保留主键和任务索引，不预建未使用的
  actor/action/时间组合。
- `insight_snapshots`：已有任务/运行时间索引和分片索引覆盖查询范围。
  单次运行内按路径排序暂不加索引；需先证明单次运行规模与排序成本。
- `task_runs`：`(task_id, run_epoch)` 主键覆盖 `ListTaskRunTotals`，已有
  完成时间和 Owner/完成时间索引，未新增重复历史统计索引。
- `scheduler_leases`、`worker_event_cursors`：按主键定位；Lease 条件查询
  不需要再按 owner/epoch/expires_at 建复合索引。
- `agent_snapshots`：已有 `(worker_id, received_at DESC)`；
  `result_chunks`：`(result_id, chunk_index)` 主键同时覆盖读取、续传和级联删除。
- `observation_queues`：活动任务唯一索引和结束时间清理索引；
  `observation_shard_counts`、`observation_execution_checkpoints`、
  `observation_unit_checkpoints`：任务或 execution 前导主键覆盖连接、更新和清理。
- `observation_results`：维度复合主键覆盖计数 UPSERT；
  `observation_remote_syncs`：主键、完成时间和未结束 deadline 部分索引
  覆盖同步结果和超时扫描。
- `observation_live_progress`：按 attempt 主键写入与连接；保留已有保留期
  清理行为，不为跨表 CASE 清理表达式盲目添加无法匹配的普通时间索引。
- `observation_events`：主键、事件去重唯一约束、pending、ready、Remote
  待处理和已处理清理索引覆盖投影队列。
- `observation_entities`：实体复合主键、有效 execution 表达式索引和有效
  Task 标识表达式索引覆盖投影函数。
- `observation_dirty_executions`、`observation_pipeline`、
  `observation_remote_sync_exclusions`：主键覆盖去重、单例状态和排除检查。

## 升级、验证与回滚

使用当前分支构建的 `dataflux-db`，按既有部署流程先运行迁移 Job，
再滚动更新 Server；Server 最低 schema 版本为 55。不用 Server 启动过程
建索引。生产执行前确认可用磁盘和维护窗口，监控索引进度、写入延迟和
复制延迟，不能将在线建索引理解为无锁、无 I/O 或固定几分钟完成。

仓库示例迁移 Job 不设置 `activeDeadlineSeconds`，并设 `backoffLimit: 0`，
避免长时间建索引被固定期限终止，以及失败后自动重试 dirty migration。
部署脚本默认等待 3600 秒，可在 `deploy/.env` 设置正整数
`MIGRATION_WAIT_TIMEOUT_SECONDS`。这只是客户端等待上限，不是索引构建
耗时承诺；轮询检测到 `Failed=True` 即打印日志并退出，不等满总时限；
超时保留 Job 并阻止 Server 更新。重跑脚本不会自动删除未完成
或失败的 Job；成功后会用本次镜像重新运行 migrator。恢复命令见
[部署脚本说明](deployment-scripts.md)。生产 Helm/发布平台的独立执行期限
仍需按实际配置检查，不能仅修改本仓库就认为已解除线上限制。

每个 up 文件只包含一个 `CREATE INDEX CONCURRENTLY`，000046–000055 的
down 文件各包含一个 `DROP INDEX CONCURRENTLY`。上游 000044/000045 的
down 原样保留 `DROP INDEX IF EXISTS`，回退这两步会获取普通删除索引所需的锁，
应安排维护窗口。当前 migrator 默认将一个文件作为一次 SQL
执行，不能在同一文件堆叠多条并发建索引，也不能加 `BEGIN/COMMIT`。
不使用 `IF NOT EXISTS`，避免把同名错误定义或无效索引误当作升级成功。

按环境注入 `DATAFLUX_PG_DSN` 后：

```bash
dataflux-db up
```

在目标库确认迁移完成、索引有效，再用实际 command ID 检查查询：

```sql
SELECT version, dirty FROM schema_migrations;

SELECT indexrelid::regclass AS index_name, indisvalid, indisready,
       pg_get_indexdef(indexrelid)
FROM pg_index
WHERE indrelid = 'shard_events'::regclass;

EXPLAIN (ANALYZE, BUFFERS)
SELECT payload
FROM shard_events
WHERE command_id = '<实际 command_id>' AND event_type = 'command_result'
ORDER BY received_at DESC
LIMIT 1;
```

应看到 `version=55, dirty=false`、新增索引 `indisvalid/indisready=true`，
命令结果查询使用 `shard_events_command_lookup_idx` 而不是顺序扫描，
且无需额外排序。线上延迟、磁盘读取和写入开销必须在部署后实测，不能用
测试库的小数据执行时间承诺亚毫秒生产响应。

并发建索引失败可能留下无效索引和 dirty migration。先定位失败版本及
该索引的 `pg_get_indexdef`、`indisvalid`、`indisready` 和当前构建进度，
确认没有仍在执行的构建后，由 DBA 清理失败产物并修复迁移版本再重试。
不要直接清除 dirty 标记或使用 `IF NOT EXISTS` 跳过异常。

若只回滚本分支在 development 之后新增的索引，先部署兼容 schema 45 的
development Server，随后用本次 migrator：

```bash
dataflux-db down 45
```

此回滚只移除 000046–000055 的索引，不删除数据，保留上游 000044/000045。
若需回到 43，必须先切换到兼容 schema 43 的旧 Server，并评估上游两步
down 的锁影响。不应把这些命令用于回滚后续包含其他结构变更的版本。

本分支合并 development 时重排了尚未合入上游的索引迁移。已执行过本分支
旧编号迁移的测试库不能仅凭 `version=55` 判断迁移定义一致；应重建隔离测试库。
若旧编号已经用于持久环境，先核对实际索引与迁移历史，再制定专门的升级方案，
不要直接 force 版本或套用这里的回滚命令。

## 回归覆盖

`migrations/query_indexes_test.go` 校验并发单语句格式，在隔离 schema 中
通过真实 migrator 从 43 和 development 的 45 升级、重复升级、回滚并重新升级，
检查索引有效性及不存在重复定义的新增索引。
测试数据包括 2,000 个任务、attempt、命令、结果会话和执行历史，以及
20,000 条事件。执行计划测试不关闭顺序扫描，验证实际 SQL 能选择新增索引；
另外验证参数化 generic plan、没有 event_type 条件的命令引用查询和最新
结果选择。执行计划证据只适用于测试数据分布，不替代生产容量验证。
