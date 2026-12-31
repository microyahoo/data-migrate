# 告警规则目录

由 `generate.py` 生成。表达式均为完整PromQL，不依赖recording rule；`for`是额外持续时间。

每个集群对应一个独立数据源，同一份规则可绑定多个数据源（按数据源独立评估）；表达式不匹配 cluster 标签，告警身份仅 namespace。核心规则见[core.yaml](rules/core.yaml)，可选规则见[optional.yaml](rules/optional.yaml)。

| 层级 | 规则名 | 告警项目 | 持续时间 | 级别 |
| --- | --- | --- | --- | --- |
| 核心 | `DataFluxServiceUnavailable` | 业务服务无可用副本 | 1m | 严重 |
| 核心 | `DataFluxHARedundancyLow` | Server HA冗余不足 | 5m | 警告 |
| 核心 | `DataFluxMetricsUnavailableWarning` | 指标抓取全部中断 | 2m | 警告 |
| 核心 | `DataFluxMetricsUnavailableCritical` | 指标抓取全部中断 | 5m | 严重 |
| 核心 | `DataFluxDependencyUnavailableWarning` | PostgreSQL／Redis不可用 | 1m | 警告 |
| 核心 | `DataFluxDependencyUnavailableCritical` | PostgreSQL／Redis不可用 | 5m | 严重 |
| 核心 | `DataFluxHTTPServerErrorRate` | HTTP服务端错误异常 | 5m | 警告 |
| 核心 | `DataFluxServerOOMKilled` | Server发生新的OOMKilled | 0s | 严重 |
| 核心 | `DataFluxServerCrashLoop` | Server持续CrashLoopBackOff | 2m | 严重 |
| 核心 | `DataFluxServerFrequentRestarts` | Server频繁重启 | 0s | 严重 |
| 核心 | `DataFluxTaskQueueTooLong` | 任务启动排队过久 | 1m | 警告 |
| 核心 | `DataFluxTaskDispatchWaitTooLong` | 执行内分片调度等待过久 | 1m | 警告 |
| 核心 | `DataFluxTaskImportStalled` | 导入阶段无进展 | 1m | 警告 |
| 核心 | `DataFluxTaskExecutionStalled` | 传输／校验阶段无进展 | 1m | 警告 |
| 核心 | `DataFluxTaskUnobservableTooLong` | 执行长期不可观测／终态未收敛 | 1m | 警告 |
| 核心 | `DataFluxTaskExecutionFailed` | 任务执行失败事件 | 0s | 警告 |
| 核心 | `DataFluxRemoteSyncFailed` | Remote同步失败事件 | 0s | 警告 |
| 核心 | `DataFluxRegionWithoutEligibleWorkers` | 区域有到期任务但无基础合格Worker | 5m | 严重 |
| 核心 | `DataFluxWorkerOffline` | 可调度Worker离线 | 3m | 警告 |
| 核心 | `DataFluxWorkerResourceSampleStale` | Worker资源样本缺失／过期 | 5m | 警告 |
| 核心 | `DataFluxWorkerCriticalPressure` | Worker综合资源压力过高 | 3m | 警告 |
| 核心 | `DataFluxWorkerMemoryHigh` | Worker内存使用率过高 | 5m | 警告 |
| 核心 | `DataFluxWorkerCPUHigh` | Worker CPU使用率过高 | 5m | 警告 |
| 核心 | `DataFluxWorkerLoadHigh` | Worker主机负载过高 | 5m | 警告 |
| 核心 | `DataFluxWorkerFilesystemFullWarning` | Worker文件系统空间不足 | 10m | 警告 |
| 核心 | `DataFluxWorkerFilesystemFullCritical` | Worker文件系统空间不足 | 5m | 严重 |
| 核心 | `DataFluxWorkerCollectorUnavailable` | Worker资源快照停止／未启用 | 1m | 严重 |
| 核心 | `DataFluxBusinessObservationInvalidWarning` | 业务观测失效／停止 | 2m | 警告 |
| 核心 | `DataFluxBusinessObservationInvalidCritical` | 业务观测持续失效／停止 | 5m | 严重 |
| 核心 | `DataFluxInventoryUnavailable` | 任务库存采集异常 | 5m | 警告 |
| 核心 | `DataFluxObservationEventQuarantined` | 生命周期事件隔离 | 1m | 严重 |
| 核心 | `DataFluxBusinessDetailsTruncated` | 业务告警明细被截断 | 1m | 严重 |
| 可选 | `DataFluxHTTPP95Slow` | HTTP普通API耗时过高 | 5m | 警告 |
| 可选 | `DataFluxDatabaseErrors` | PostgreSQL／Redis操作错误持续增长 | 1m | 警告 |
| 可选 | `DataFluxPostgresDeadlock` | PostgreSQL发生死锁 | 0s | 警告 |
| 可选 | `DataFluxPostgresP95Slow` | postgres操作P95耗时过高 | 5m | 警告 |
| 可选 | `DataFluxRedisP95Slow` | redis操作P95耗时过高 | 5m | 警告 |
| 可选 | `DataFluxPostgresLongOperation` | PostgreSQL有操作超过30秒 | 60s | 警告 |
| 可选 | `DataFluxRedisPoolCongested` | Redis连接池等待偏高且仍有排队 | 5m | 警告 |
| 可选 | `DataFluxPostgresPoolBusy` | PostgreSQL连接池持续接近上限 | 10m | 警告 |
| 可选 | `DataFluxProjectionStopped` | 生命周期归并停止／未启用 | 2m | 警告 |
| 可选 | `DataFluxProjectionBacklog` | 生命周期归并积压 | 2m | 警告 |
| 可选 | `DataFluxCleanupNeverSucceeded` | 诊断清理首次长期未成功 | 2h | 警告 |
| 可选 | `DataFluxCleanupStopped` | 诊断清理停止 | 5m | 警告 |
| 可选 | `DataFluxCleanupOverdue` | 诊断数据清理积压 | 30m | 警告 |
| 可选 | `DataFluxWorkerProtocolUnsupported` | 在线Worker未协商资源协议 | 10m | 警告 |
| 可选 | `DataFluxWorkerResourceDomainUnavailable` | Worker适用资源域不可用 | 5m | 警告 |
| 可选 | `DataFluxCancelingBacklogPresent` | 持续存在取消／删除收尾积压 | 10m | 警告 |
| 核心 | `DataFluxRCDAssignmentUnresolved` | 独立 rcd 分片长期待核验 | 5m | 警告 |
| 可选 | `DataFluxMultipleAvailableReplicas` | 多个可用副本异常线索 | 2m | 警告 |
| 可选 | `DataFluxDependencyCheckStoppedPostgres` | postgres依赖检查停止／缺失 | 2m | 警告 |
| 可选 | `DataFluxDependencyCheckStoppedRedis` | redis依赖检查停止／缺失 | 2m | 警告 |
| 可选 | `DataFluxKSMDeploymentSignalsMissing` | Server Deployment观测信号缺失 | 5m | 警告 |
