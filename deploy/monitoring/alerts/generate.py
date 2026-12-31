import argparse
import json
from pathlib import Path

ROOT = Path(__file__).parent
# 每个集群对应一个独立数据源（obs 侧一规则可绑多个数据源、按数据源独立评估），
# 表达式不匹配 cluster 标签：序列自带的 cluster 不参与选择与聚合，告警身份仅 namespace。
# 注意：若某查询端点同时包含多集群数据，此模式不适用（需重新引入 cluster 匹配）。
ENV = "namespace"
TARGET = ENV + ",job,instance"
WORKER = TARGET + ",worker_id,region"
EXECUTION = TARGET + ",task_id,execution_id"
APP = 'namespace="dataflux",job="dataflux-metrics"'
KSM = 'namespace="dataflux",service="kube-state-metrics"'
# 存在性规则的身份只含 namespace：数据完全缺失时无法从数据推断环境身份，
# 环境区分由 obs 事件所属数据源提供。
SCOPE = 'label_replace(vector(1), "namespace", "dataflux", "", "")'
RULES = []


def metric(name, labels=""):
    return f'{name}{{{APP}{"," + labels if labels else ""}}}'


def and_on(left, right, keys=TARGET):
    return f'({left})\nand on({keys})\n({right})'


def aggregate(expression, keys=ENV, operator="max"):
    return f'{operator} by({keys}) (\n{expression}\n)'


def sample_fresh(expression, age=60):
    return f'({expression}) and (time() - timestamp({expression}) >= 0) and (time() - timestamp({expression}) <= {age})'


UP = aggregate(sample_fresh(metric("up")), TARGET)
TARGET_OK = f'{UP} == 1'
LEADER = and_on(f'{metric("dataflux_observation_projection_enabled")} == 1', TARGET_OK)


def timestamp_ok(source, age):
    return f'({source} > 0) and (time() - {source} >= 0) and (time() - {source} <= {age})'


def snapshot(collector, age, valid=None):
    labels = f'collector="{collector}"'
    expression = and_on(f'{metric("dataflux_metrics_collector_enabled", labels)} == 1',
                        timestamp_ok(metric("dataflux_metrics_snapshot_last_success_timestamp_seconds", labels), age),
                        TARGET + ",collector")
    expression = and_on(expression, TARGET_OK)
    if valid:
        expression = and_on(expression, f'{metric(valid)} == 1')
    return expression


WORKER_OK = snapshot("worker", 30)
BUSINESS_OK = snapshot("business", 30, "dataflux_business_observation_valid")
ONLINE = and_on(f'{metric("dataflux_worker_connected")} == 1', WORKER_OK)
RESOURCE_OK = and_on(ONLINE, f'{metric("dataflux_worker_resource_protocol_supported")} == 1', WORKER)
RESOURCE_OK = and_on(RESOURCE_OK, metric("dataflux_worker_resource_sample_state", 'state="fresh"') + ' == 1', WORKER)


def business(name, labels=""):
    return and_on(metric("dataflux_" + name, labels), BUSINESS_OK)


def worker(name, labels="", resource=False, domain=None):
    expression = and_on(metric("dataflux_worker_" + name, labels), RESOURCE_OK if resource else WORKER_OK,
                        WORKER if resource else TARGET)
    if domain:
        domain_metric = metric("dataflux_worker_resource_domain_state", f'domain="{domain}",state="available"')
        expression = and_on(expression, domain_metric + ' == 1', WORKER)
    return expression


def ksm(name, labels=""):
    return sample_fresh(f'{name}{{{KSM}{"," + labels if labels else ""}}}', 90)


DESIRED = aggregate(ksm("kube_deployment_spec_replicas", 'deployment="dataflux-server"'))
AVAILABLE = aggregate(ksm("kube_deployment_status_replicas_available", 'deployment="dataflux-server"'))
# owner_is_controller 用负向匹配器：老版本 kube-state-metrics 不暴露该标签，正向过滤 "true" 会静默匹配 0 序列；
# !="false" 同时兼容带标签（true）与不带标签两种 KSM 版本。
POD_OWNER = aggregate(ksm("kube_pod_owner", 'owner_kind="ReplicaSet",owner_is_controller!="false"'), ENV + ",pod,owner_name")
REPLICA_OWNER = aggregate(ksm("kube_replicaset_owner", 'owner_kind="Deployment",owner_name="dataflux-server",owner_is_controller!="false"'), ENV + ",replicaset")
REPLICA_OWNER = f'label_replace({REPLICA_OWNER}, "owner_name", "$1", "replicaset", "(.*)")'
SERVER_PODS = aggregate(f'{POD_OWNER}\n* on({ENV},owner_name) group_left()\n{REPLICA_OWNER}', ENV + ",pod")
RUNNING = aggregate(and_on(aggregate(ksm("kube_pod_container_status_running", 'container="dataflux-server"'), ENV + ",pod"), SERVER_PODS, ENV + ",pod"), operator="sum")


def add(identity, title, expression, duration, severity, section, note="", event=False):
    RULES.append({"alert": identity, "expr": expression, "for": duration,
                  "labels": {"severity": severity, "category": section},
                  "annotations": {"summary": title, "description": note},
                  "event": event})


add("DataFluxServiceUnavailable", "业务服务无可用副本", and_on(f'{AVAILABLE} == 0', f'{DESIRED} > 0', ENV), "1m", "critical", "availability",
    "只表示Deployment没有可用副本，不等于业务Service端点数；readiness必须绑定主节点。KSM缺失转独立观测源告警。")
ha = and_on(f'{RUNNING} > 0', f'{RUNNING} < on({ENV}) {DESIRED}', ENV)
add("DataFluxHARedundancyLow", "Server HA冗余不足", ha, "5m", "warning", "availability",
    "备Server NotReady正常；不使用available<desired。Running仅匹配目标Deployment和主容器，KSM重复抓取先去重。")
no_targets = f'{SCOPE}\nunless on({ENV})\n({aggregate(UP)} == 1)'
for duration, severity, suffix in [("2m", "warning", "Warning"), ("5m", "critical", "Critical")]:
    add("DataFluxMetricsUnavailable" + suffix, "指标抓取全部中断", no_targets, duration, severity, "availability",
        "目标全部up=0与全部消失使用同一namespace身份，环境由obs事件所属数据源区分；主备指标均可抓取，不用它证明业务主节点就绪。")
dependency = metric("dataflux_dependency_check_last_completed_timestamp_seconds")
dep_up = and_on(and_on(metric("dataflux_dependency_up"), timestamp_ok(dependency, 60), TARGET + ",dependency"), LEADER)
for duration, severity, suffix in [("1m", "warning", "Warning"), ("5m", "critical", "Critical")]:
    add("DataFluxDependencyUnavailable" + suffix, "PostgreSQL／Redis不可用", aggregate(f'({dep_up}) == 0', ENV + ",dependency"), duration, severity, "availability",
        "限定当前归并主节点，备用节点完成时间=0不报警；未配置Redis不产生此事件。检查过期由检查停止告警覆盖。")
http_keys = ENV + ",route"
api_requests = metric("dataflux_http_requests_total", 'request_kind="api"')
api_errors = metric("dataflux_http_requests_total", 'request_kind="api",status_code=~"5[0-9][0-9]|aborted"')
http_total = aggregate(f'increase({api_requests}[5m])', http_keys, "sum")
http_errors = aggregate(f'increase({api_errors}[5m])', http_keys, "sum")
add("DataFluxHTTPServerErrorRate", "HTTP服务端错误异常", f'({http_errors} / {http_total} > 0.05) and ({http_total} >= 20) and ({http_errors} >= 5)', "5m", "warning", "availability",
    "按route聚合普通API；不混入SSE、上传下载、静态资源与探针。无请求时不补0，不触发。")
container_keys = ENV + ",pod,container"
restarts = aggregate(f'increase(kube_pod_container_status_restarts_total{{{KSM},container="dataflux-server"}}[5m])', container_keys)
oom = aggregate(ksm("kube_pod_container_status_last_terminated_reason", 'container="dataflux-server",reason="OOMKilled"'), container_keys)
add("DataFluxServerOOMKilled", "Server发生新的OOMKilled", and_on(and_on(f'{oom} == 1', f'{restarts} > 0', container_keys), SERVER_PODS, ENV + ",pod"), "0s", "critical", "availability",
    "要求近5分钟发生重启，避免历史last_terminated_reason常驻导致持续误报；平台事件型通知，不发送恢复，不保证监控中断期间补报。", True)
crash = aggregate(ksm("kube_pod_container_status_waiting_reason", 'container="dataflux-server",reason="CrashLoopBackOff"'), container_keys)
add("DataFluxServerCrashLoop", "Server持续CrashLoopBackOff", and_on(f'{crash} == 1', SERVER_PODS, ENV + ",pod"), "2m", "critical", "availability")
frequent = aggregate(f'increase(kube_pod_container_status_restarts_total{{{KSM},container="dataflux-server"}}[15m])', container_keys)
add("DataFluxServerFrequentRestarts", "Server频繁重启", and_on(f'{frequent} >= 3', SERVER_PODS, ENV + ",pod"), "0s", "critical", "availability",
    "滚动15分钟不少于3次；已有平台统一规则时复用，不重复建规则。")

# task 类告警身份附带任务链接与创建人（源序列自带标签）：task_url 稳定，owner_display_name 可变。
# 状态类改名会漂移指纹（旧告警挂起、按新标签触发新告警）；恢复通知已关闭，不会误发假恢复。
# 事件类（失败时间戳24h去重）只加 task_url：可变标签会让同一次失败在改名后重发，破坏仅报一次的承诺。
execution_keys = ENV + ",task_id,execution_id,task_url,owner_display_name"
event_keys = ENV + ",task_id,execution_id,task_url"
add("DataFluxTaskQueueTooLong", "任务启动排队过久", aggregate(f'({business("task_queue_wait_seconds")}) > 1800', ENV + ",task_id,queue_id,task_url,owner_display_name"), "1m", "warning", "task_sync",
    "当前已到期队列等待超过30分钟，再持续1分钟。reason与名称不加入告警指纹；owner与链接随身份展示，改名会触发新告警。")
add("DataFluxTaskDispatchWaitTooLong", "执行内分片调度等待过久", aggregate(f'({business("task_dispatch_wait_seconds")}) > 1800', execution_keys), "1m", "warning", "task_sync",
    "剩余非终态分片全部pending的持久化等待；reason变化不重置计时，也不重置告警身份。")
for phase, threshold, identity, title in [("importing", 900, "DataFluxTaskImportStalled", "导入阶段无进展"), ("transferring|verifying", 1800, "DataFluxTaskExecutionStalled", "传输／校验阶段无进展")]:
    progress = business("task_no_progress_observable_seconds", f'phase=~"{phase}"')
    observable = f'{metric("dataflux_task_execution_observable")} == 1'
    expression = aggregate(and_on(f'({progress}) > {threshold}', observable, EXECUTION), execution_keys)
    add(identity, title, expression, "1m", "warning", "task_sync", "仅累计确认可观测的间隔，采集失败和切主空白冻结；有效零速本身不等于停滞。")
add("DataFluxTaskUnobservableTooLong", "执行长期不可观测／终态未收敛", aggregate(f'({business("task_execution_unobservable_seconds")}) > 1800', execution_keys), "1m", "warning", "task_sync",
    "覆盖worker_disconnected/shard_unknown/reconciling/no_active_work/unsupported_progress/terminal_not_finalized；不能要求execution_observable=1。")
for identity, title, name, keys in [
    ("DataFluxTaskExecutionFailed", "任务执行失败事件", "task_execution_failure_timestamp_seconds", event_keys),
    ("DataFluxRemoteSyncFailed", "Remote同步失败事件", "remote_sync_failure_timestamp_seconds", ENV + ",remote_id,sync_id"),
]:
    source = metric("dataflux_" + name)
    add(identity, title, aggregate(timestamp_ok(source, 86400), keys), "0s", "warning", "task_sync",
        "24小时事件窗口，不套瞬时business valid门槛。任务按execution_id、Remote按sync_id持久去重至少25小时，关闭恢复；repeat_interval不能替代去重。关键任务可配置升级。", True)
due = aggregate(aggregate(business("region_due_tasks"), ENV + ",region,task_type"), ENV + ",region", "sum")
eligible = aggregate(business("region_eligible_workers"), ENV + ",region")
add("DataFluxRegionWithoutEligibleWorkers", "区域有到期任务但无基础合格Worker", and_on(f'{due} > 0', f'{eligible} == 0', ENV + ",region"), "5m", "critical", "task_sync",
    "先按task_type去重再按region求和，不能把多个Server快照相加。eligible缺失不是0；指标不证明满足每个任务所有约束。")

# worker 告警身份附带 worker 详情链接与 IP（源序列自带标签）：worker_url 由 Server 从 DATAFLUX_PUBLIC_URL 生成，
# ip_address 来自 Agent gRPC 连接。两者随 Worker 重建而变化，会引起指纹漂移；Worker 重建后旧告警本就应重新评估，可接受。
# 未配置 public_url 时标签值为空串，告警照常工作，仅无链接。
worker_keys = ENV + ",worker_id,region,worker_url,ip_address"
offline = and_on(f'({worker("connected")}) == 0', metric("dataflux_worker_scheduling_state", 'state="enabled"') + ' == 1', WORKER)
add("DataFluxWorkerOffline", "可调度Worker离线", aggregate(offline, worker_keys), "3m", "warning", "worker_resources",
    "主动禁用调度的维护Worker默认不报警；快照失效是未知，不是离线或恢复。")
sample = metric("dataflux_worker_resource_sample_state", 'state=~"missing|aging|stale"') + ' == 1'
sample = and_on(and_on(sample, ONLINE, WORKER), f'{metric("dataflux_worker_resource_protocol_supported")} == 1', WORKER)
add("DataFluxWorkerResourceSampleStale", "Worker资源样本缺失／过期", aggregate(sample, worker_keys), "5m", "warning", "worker_resources")
pressure = worker("resource_pressure_state", 'state="critical"', True, "pressure")
add("DataFluxWorkerCriticalPressure", "Worker综合资源压力过高", aggregate(f'({pressure}) == 1', worker_keys), "3m", "warning", "worker_resources",
    "采用Server原生综合压力和恢复算法；不是任意单项超过90%就自行构造综合压力。")
add("DataFluxWorkerMemoryHigh", "Worker内存使用率过高", aggregate(f'({worker("memory_utilization_ratio", resource=True, domain="memory")}) > 0.9', worker_keys), "5m", "warning", "worker_resources")
# CPU/负载单项告警：与综合压力规则独立，只在样本新鲜且 cpu 资源域可用时评估；
# 阈值仅提示关注，不构成调度熔断依据。负载按 host_load1 / cpu_capacity_cores 归一化，
# 核数缺失或为0不评估，避免除零与未知容量下的误报。
add("DataFluxWorkerCPUHigh", "Worker CPU使用率过高", aggregate(f'({worker("cpu_utilization_ratio", resource=True, domain="cpu")}) > 0.9', worker_keys), "5m", "warning", "worker_resources",
    "采样窗口内有效CPU使用率超过90%持续5分钟。与综合压力规则独立，单项阈值仅提示需关注，不构成调度熔断依据。")
cpu_cores = worker("cpu_capacity_cores", resource=True, domain="cpu")
host_load = worker("host_load1", resource=True, domain="cpu")
add("DataFluxWorkerLoadHigh", "Worker主机负载过高", aggregate(f'((({host_load}) / ({cpu_cores})) and (({cpu_cores}) > 0)) > 2', worker_keys), "5m", "warning", "worker_resources",
    "一分钟负载超过CPU核数2倍持续5分钟，表示主机整体排队过载（含其他进程）。核数来自cpu_capacity_cores，缺失或为0不评估；主机负载不等于Worker自身CPU使用率。")
# 文件系统满告警仅评估系统盘（role=root）；Agent 另行上报 remote 挂载盘与显式
# 数据/日志路径（如 rclone_log），这些盘满不告警，由 Grafana 面板与人工巡检覆盖。
capacity = metric("dataflux_worker_filesystem_capacity_bytes", 'read_only!="true",role="root"')
free = metric("dataflux_worker_filesystem_available_bytes", 'read_only!="true",role="root"')
fs_available = metric("dataflux_worker_filesystem_available", 'read_only!="true",role="root"')
fs_used = and_on(f'((1 - {free} / {capacity}) and ({capacity} > 0) and ({fs_available} == 1))', RESOURCE_OK, WORKER)
for threshold, duration, severity, suffix in [(0.9, "10m", "warning", "Warning"), (0.95, "5m", "critical", "Critical")]:
    add("DataFluxWorkerFilesystemFull" + suffix, "Worker文件系统空间不足", aggregate(f'({fs_used}) > {threshold}', worker_keys + ",filesystem_id"), duration, severity, "worker_resources",
        "逐文件系统判断且仅评估系统盘（role=root），排除只读挂载及 remote 挂载盘与显式数据/日志路径；挂载的其他盘满不告警，由看板与人工巡检覆盖。通知补充path/mount_point/role/capacity_id；共享存储仅在身份明确时合并，默认不跨Worker误去重。路径白名单由部署决定。")

for collector, valid, age, duration, severity, identity, title in [
    ("worker", None, 120, "1m", "critical", "DataFluxWorkerCollectorUnavailable", "Worker资源快照停止／未启用"),
    ("business", "dataflux_business_observation_valid", 120, "2m", "warning", "DataFluxBusinessObservationInvalidWarning", "业务观测失效／停止"),
    ("business", "dataflux_business_observation_valid", 120, "5m", "critical", "DataFluxBusinessObservationInvalidCritical", "业务观测持续失效／停止"),
    ("task_inventory", "dataflux_task_inventory_valid", 300, "5m", "warning", "DataFluxInventoryUnavailable", "任务库存采集异常"),
]:
    healthy = aggregate(snapshot(collector, age, valid))
    add(identity, title, f'{SCOPE}\nunless on({ENV})\n({healthy} == 1)', duration, severity, "observability",
        f'本环境明确要求{collector}启用；全部误关闭、成功时间缺失/为0/未来值均为异常，备用节点0不单独报警。计划关闭时禁用这条期望规则。无主/全抓取中断时抑制重复通知，不把未知发成恢复。')
projection_success = metric("dataflux_observation_projection_last_success_timestamp_seconds")
PROJECTION_OK = and_on(LEADER, timestamp_ok(projection_success, 60))
add("DataFluxObservationEventQuarantined", "生命周期事件隔离", aggregate(and_on(f'{metric("dataflux_observation_events_quarantined")} > 0', PROJECTION_OK)), "1m", "critical", "observability",
    "人工修复，不能直接跳过后宣布业务数据完整；归并状态过期由归并停止兜底。")
dropped = aggregate(business("business_metrics_detail_series_dropped"), ENV + ",kind")
add("DataFluxBusinessDetailsTruncated", "业务告警明细被截断", f'{dropped} > 0', "1m", "critical", "observability",
    "使用当前快照遗漏Gauge，不用逐轮累计dropped_total；按kind定位执行/队列/失败/分片，明细缺失可能造成对象级漏报。")

api_histogram = metric("dataflux_http_request_duration_seconds_bucket", 'request_kind="api"')
api_count = metric("dataflux_http_request_duration_seconds_count", 'request_kind="api"')
hist = aggregate(f'rate({api_histogram}[5m])', http_keys + ",le", "sum")
count = aggregate(f'increase({api_count}[5m])', http_keys, "sum")
add("DataFluxHTTPP95Slow", "HTTP普通API耗时过高", f'(histogram_quantile(0.95, {hist}) > 1) and ({count} >= 20)', "5m", "warning", "optional_diagnostics",
    "1秒仅为普通API初始阈值；上线前按route拆阈值，近5分钟至少20次完成请求。")
db_keys = ENV + ",pod,database,pool,operation,error_type"
db_errors = metric("dataflux_database_errors_total", 'error_type=~"connection|timeout|pool_timeout|pool_exhausted|server"')
add("DataFluxDatabaseErrors", "PostgreSQL／Redis操作错误持续增长", f'{aggregate(f"increase({db_errors}[5m])", db_keys, "sum")} >= 3', "1m", "warning", "optional_diagnostics",
    "按database/pool区分，不统计not_found和普通canceled；operation可能嵌套，次数不等于独立事故数。")
deadlocks = metric("dataflux_database_errors_total", 'database="postgres",error_type="deadlock"')
add("DataFluxPostgresDeadlock", "PostgreSQL发生死锁", f'{aggregate(f"increase({deadlocks}[5m])", ENV + ",pod,database,pool,operation", "sum")} > 0', "0s", "warning", "optional_diagnostics",
    "滚动5分钟窗口，不将序列化重试与死锁混为一谈。")
for database, limit, identity in [("postgres", 1, "DataFluxPostgresP95Slow"), ("redis", 0.1, "DataFluxRedisP95Slow")]:
    keys = ENV + ",pod,database,pool,operation"
    labels = f'database="{database}",operation!~"acquire|connect|prepare"'
    histogram = aggregate(f'rate({metric("dataflux_database_operation_duration_seconds_bucket", labels)}[5m])', keys + ",le", "sum")
    count = aggregate(f'increase({metric("dataflux_database_operation_duration_seconds_count", labels)}[5m])', keys, "sum")
    add(identity, database + "操作P95耗时过高", f'(histogram_quantile(0.95, {histogram}) > {limit}) and ({count} >= 20)', "5m", "warning", "optional_diagnostics",
        "客户端驱动操作耗时，可能包括结果消费、网络和等待，不是纯SQL执行耗时；按operation设置阈值。")
# P95 按 pool/operation 聚合：高频序列里，单条长查询被大量快查询稀释；低频序列
# （如 inventory 的 with）又达不到 20 次门槛。用直方图唯一的最大有限桶 30 秒做差，
# 只要窗口内出现过 >30s 的操作就触发，不看调用次数。
# 旧写法分别对两个桶做 increase 再相减，曾在引擎侧产生过假值；改成先对原始桶值
# 做差、再对差值序列做 increase：只对差值序列外推一次，同时保留 increase 的计数器
# 重置处理（delta 按 gauge 处理，进程重启归零后会漏报）。round 把外推误差收回
# 整数次数（边界处可能 ±1），显式 15s 子查询步长避免平台默认步长不一致。
pg_long_keys = ENV + ",pod,database,pool,operation"
pg_long_labels = 'database="postgres",operation!~"acquire|connect|prepare"'
pg_long_total = aggregate(metric("dataflux_database_operation_duration_seconds_bucket", pg_long_labels + ',le="+Inf"'), pg_long_keys, "sum")
pg_long_within = aggregate(metric("dataflux_database_operation_duration_seconds_bucket", pg_long_labels + ',le="30"'), pg_long_keys, "sum")
pg_long_diff = f'({pg_long_total}\n-\n{pg_long_within})'
add("DataFluxPostgresLongOperation", "PostgreSQL有操作超过30秒", f'round(increase(({pg_long_diff})[10m:15s])) > 0', "60s", "warning", "optional_diagnostics",
    "最近10分钟内出现耗时超过30秒的数据库操作（触发值=次数，不是秒数，边界处可能±1）。30秒是直方图最大有限桶；P95在高频序列里会被大量快查询稀释，低频序列又达不到20次门槛，本规则都不受影响。按pool/operation定位，具体SQL见 database operation slow 日志。操作结束后才计入，不能发现仍在卡住的查询。")
pool_keys = ENV + ",pod,database,pool"
redis_wait_total = metric("dataflux_database_pool_wait_duration_seconds_total", 'database="redis"')
redis_waits_total = metric("dataflux_database_pool_waits_total", 'database="redis"')
redis_wait = aggregate(f'rate({redis_wait_total}[5m])', pool_keys, "sum")
redis_waits = aggregate(f'rate({redis_waits_total}[5m])', pool_keys, "sum")
redis_pending = aggregate(and_on(metric("dataflux_database_pool_pending_requests", 'database="redis"'), TARGET_OK), pool_keys)
add("DataFluxRedisPoolCongested", "Redis连接池等待偏高且仍有排队", f'({redis_wait} / {redis_waits} > 0.05) and ({redis_waits} > 0) and ({redis_pending} > 0)', "5m", "warning", "optional_diagnostics",
    "有等待时平均等待>50ms且当前仍排队；无等待时0/0不会触发。不把PoolSize参考值当硬限制。")
pg_acquired = aggregate(and_on(metric("dataflux_database_pool_connections", 'database="postgres",state="acquired"'), TARGET_OK), pool_keys)
pg_limit = aggregate(and_on(metric("dataflux_database_pool_limit", 'database="postgres"'), TARGET_OK), pool_keys)
add("DataFluxPostgresPoolBusy", "PostgreSQL连接池持续接近上限", f'({pg_acquired} / {pg_limit} > 0.9) and ({pg_limit} > 0)', "10m", "warning", "optional_diagnostics",
    "只作持续饱和预警，不据此证明请求超时；PG pool_timeouts包含上下文取消，不能直接解释成连接池耗尽。")
projector_healthy = aggregate(and_on(LEADER, timestamp_ok(projection_success, 120)))
add("DataFluxProjectionStopped", "生命周期归并停止／未启用", f'{SCOPE} unless on({ENV}) ({projector_healthy} == 1)', "2m", "warning", "optional_diagnostics",
    "空批次也更新成功时间；预期启用，不依赖business_enabled。隔离事件与观测失效优先保留根因通知。")
add("DataFluxProjectionBacklog", "生命周期归并积压", aggregate(and_on(f'{metric("dataflux_observation_events_oldest_pending_age_seconds")} > 120', PROJECTION_OK)), "2m", "warning", "optional_diagnostics",
    "最老事件超过2分钟并持续2分钟；仅事件数量>0不告警，正常短积压允许存在。")
cleanup_enabled = and_on(f'{metric("dataflux_observation_cleanup_enabled")} == 1', LEADER)
cleanup_timestamp = metric("dataflux_observation_cleanup_last_success_timestamp_seconds")
never_cleanup = f'({cleanup_enabled}) unless on({TARGET}) ({cleanup_timestamp} > 0)'
add("DataFluxCleanupNeverSucceeded", "诊断清理首次长期未成功", aggregate(never_cleanup), "2h", "warning", "optional_diagnostics",
    "首次宽限2小时直接用for表达，避免把旧备用进程启动时间冒充本次成为主节点时间。")
cleanup_stopped = and_on(f'({cleanup_timestamp} > 0) and (time() - {cleanup_timestamp} > 7200)', cleanup_enabled)
add("DataFluxCleanupStopped", "诊断清理停止", aggregate(cleanup_stopped), "5m", "warning", "optional_diagnostics",
    "已有成功记录超过2小时未更新；无主时不把停采误作单独清理故障。")
cleanup_fresh = and_on(cleanup_enabled, timestamp_ok(cleanup_timestamp, 7200))
add("DataFluxCleanupOverdue", "诊断数据清理积压", aggregate(and_on(f'{metric("dataflux_observation_cleanup_oldest_overdue_seconds")} > 86400', cleanup_fresh)), "30m", "warning", "optional_diagnostics",
    "表示超出7天保留期后又积压1天，不是总记录年龄超过1天。")
protocol = and_on(f'{metric("dataflux_worker_resource_protocol_supported")} == 0', ONLINE, WORKER)
add("DataFluxWorkerProtocolUnsupported", "在线Worker未协商资源协议", aggregate(protocol, worker_keys), "10m", "warning", "optional_diagnostics",
    "旧Agent兼容性提示；协议预期可用才开启，不以资源域available为前提。")
domain = and_on(metric("dataflux_worker_resource_domain_state", 'state="unavailable"') + ' == 1', RESOURCE_OK, WORKER)
add("DataFluxWorkerResourceDomainUnavailable", "Worker适用资源域不可用", aggregate(domain, worker_keys + ",domain"), "5m", "warning", "optional_diagnostics",
    "not_applicable不报警；按实际部署能力决定域白名单，避免容器限制长期噪声。")
canceling = and_on(metric("dataflux_task_canceling_executions"), BUSINESS_OK)
add("DataFluxCancelingBacklogPresent", "持续存在取消／删除收尾积压", aggregate(f'({canceling}) > 0', ENV + ",region,task_type"), "10m", "warning", "optional_diagnostics",
    "该区域和任务类型的取消或删除收尾积压已持续 10 分钟。积压可能由多个任务接续产生。")
add("DataFluxRCDAssignmentUnresolved", "独立 rcd 分片长期待核验", aggregate(f'({business("rcd_oldest_unresolved_assignment_seconds")}) > 900'), "5m", "warning", "task_sync",
    "最早的待核验分配已创建超过15分钟。检查仍占用配额且分片或 attempt 为 unknown 的作业，以及已请求取消但尚无 job ID 的 attempt。结合 Agent 日志确认原作业和迟到启动均已隔离后再人工处置。")
add("DataFluxMultipleAvailableReplicas", "多个可用副本异常线索", f'{AVAILABLE} > 1', "2m", "warning", "optional_diagnostics",
    "仅在readiness明确单主且无设计变更时启用；不等于权威双主证明，更不能检查metrics Service端点>1。")
for dependency in ["postgres", "redis"]:
    completed = metric("dataflux_dependency_check_last_completed_timestamp_seconds", f'dependency="{dependency}"')
    stopped = aggregate(f'({LEADER}) unless on({TARGET}) ({timestamp_ok(completed, 60)})')
    add("DataFluxDependencyCheckStopped" + dependency.title(), dependency + "依赖检查停止／缺失", stopped, "2m", "warning", "optional_diagnostics",
        "含缺失、尚未完成及完成时间超过60秒；只匹配当前主节点。Redis规则仅在部署明确配置Redis时启用，启动有2分钟for宽限。")
missing_ksm = f'({SCOPE} unless on({ENV}) {DESIRED}) or ({SCOPE} unless on({ENV}) {AVAILABLE})'
add("DataFluxKSMDeploymentSignalsMissing", "Server Deployment观测信号缺失", missing_ksm, "5m", "warning", "optional_diagnostics",
    "只对预期存在的Deployment启用；包含KSM断采/标签不匹配/对象删除，不宣称一定是KSM进程故障。平台已有源健康规则时合并处理。")

def dump_yaml(value, indentation=0):
    prefix = " " * indentation
    lines = []
    entries = value.items() if isinstance(value, dict) else enumerate(value)
    for key, child in entries:
        marker = f"{prefix}{key}:" if isinstance(value, dict) else f"{prefix}-"
        if isinstance(child, (dict, list)) and child:
            lines.append(marker)
            lines.append(dump_yaml(child, indentation + 2))
        elif isinstance(child, str) and "\n" in child:
            lines.append(marker + " |-")
            lines.extend(" " * (indentation + 2) + line for line in child.splitlines())
        else:
            lines.append(marker + " " + json.dumps(child, ensure_ascii=False))
    return "\n".join(lines)


def generated_files():
    files = {}
    for tier in ("core", "optional"):
        selected = []
        for rule in RULES:
            if (rule["labels"]["category"] == "optional_diagnostics") != (tier == "optional"):
                continue
            copied = json.loads(json.dumps(rule))
            copied["annotations"]["notification_mode"] = "event_no_resolved" if copied.pop("event") else "state_valid_recovery_required"
            selected.append(copied)
        config = {"groups": [{"name": f"dataflux-{tier}", "interval": "15s", "rules": selected}]}
        files[ROOT / "rules" / f"{tier}.yaml"] = dump_yaml(config) + "\n"
    rows = ["# 告警规则目录", "", "由 `generate.py` 生成。表达式均为完整PromQL，不依赖recording rule；`for`是额外持续时间。", "",
            "每个集群对应一个独立数据源，同一份规则可绑定多个数据源（按数据源独立评估）；表达式不匹配 cluster 标签，告警身份仅 namespace。核心规则见[core.yaml](rules/core.yaml)，可选规则见[optional.yaml](rules/optional.yaml)。", "",
            "| 层级 | 规则名 | 告警项目 | 持续时间 | 级别 |", "| --- | --- | --- | --- | --- |"]
    for rule in RULES:
        tier = "可选" if rule["labels"]["category"] == "optional_diagnostics" else "核心"
        severity = "严重" if rule["labels"]["severity"] == "critical" else "警告"
        rows.append(f'| {tier} | `{rule["alert"]}` | {rule["annotations"]["summary"]} | {rule["for"]} | {severity} |')
    files[ROOT / "CATALOG.md"] = "\n".join(rows) + "\n"
    return files


def main():
    parser = argparse.ArgumentParser(description="Generate standalone DataFlux alert rules and catalog")
    parser.add_argument("--check", action="store_true", help="Verify generated files without changing them")
    options = parser.parse_args()
    changed = []
    for path, content in generated_files().items():
        if options.check:
            if not path.exists() or path.read_text() != content:
                changed.append(str(path.relative_to(ROOT)))
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
    if changed:
        raise SystemExit("Generated files are outdated: " + ", ".join(changed))
    optional = sum(rule["labels"]["category"] == "optional_diagnostics" for rule in RULES)
    print(f'{len(RULES)} standalone expressions: {len(RULES) - optional} core, {optional} optional; generated files {"verified" if options.check else "updated"}')


if __name__ == "__main__":
    main()
