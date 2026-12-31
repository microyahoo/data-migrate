import argparse
import json
import runpy
from pathlib import Path

ROOT = Path(__file__).parent
GENERATOR = runpy.run_path(str(ROOT.parent / "generate.py"))
RULES = {rule["alert"]: rule for rule in GENERATOR["RULES"]}
# 输入序列保留 cluster 标签（真实数据源中序列自带），验证表达式不依赖它；
# 告警身份仅 namespace（表达式不匹配、不聚合 cluster）。
BASE = {"cluster": "cluster-a", "namespace": "dataflux", "job": "dataflux-metrics", "instance": "primary:9091", "pod": "primary"}
ENV = {"namespace": "dataflux"}
TESTS = []


def labels(mapping):
    return "{" + ",".join(key + "=" + json.dumps(value) for key, value in sorted(mapping.items())) + "}"


def series(name, value, extra=None):
    return {"series": name + labels({**BASE, **(extra or {})}), "values": str(value) + "x40" if isinstance(value, (int, float)) else value}


def base(collector="business", valid=True):
    result = [series("up", 1), series("dataflux_metrics_collector_enabled", 1, {"collector": collector}),
              series("dataflux_metrics_snapshot_last_success_timestamp_seconds", "0+15x40", {"collector": collector})]
    if collector != "worker":
        result.append(series("dataflux_business_observation_valid" if collector == "business" else "dataflux_task_inventory_valid", int(valid)))
    return result


def test(name, sources, expectations):
    cases = []
    for alert, expected in expectations.items():
        cases.append({"expr": RULES[alert]["expr"], "eval_time": "10m", "exp_samples": [
            {"labels": labels({**ENV, **identity}), "value": value} for identity, value in expected
        ]})
    TESTS.append({"name": name, "interval": "15s", "input_series": sources, "promql_expr_test": cases})


test("全部目标消失与全部up零保持同一身份-缺失", [], {"DataFluxMetricsUnavailableWarning": [({}, 1)]})
test("全部目标消失与全部up零保持同一身份-失败", [series("up", 0)], {"DataFluxMetricsUnavailableWarning": [({}, 1)]})
test("备用可抓取只能证明监控可用", [series("up", 1, {"instance": "standby:9091"})], {"DataFluxMetricsUnavailableWarning": [], "DataFluxBusinessObservationInvalidWarning": [({}, 1)]})
test("业务采集正常", base(), {"DataFluxBusinessObservationInvalidWarning": []})
canceling = {"region": "idc", "task_type": "sync"}
test("取消积压已恢复时不告警", base() + [series("dataflux_task_canceling_executions", "1 0x39", canceling)],
     {"DataFluxCancelingBacklogPresent": []})
test("仍有取消收尾积压", base() + [series("dataflux_task_canceling_executions", 1, canceling)],
     {"DataFluxCancelingBacklogPresent": [(canceling, 1)]})
rcd_ages = [series("dataflux_rcd_oldest_unresolved_assignment_seconds", 901)]
test("独立 rcd 长期未收敛", base() + rcd_ages,
     {"DataFluxRCDAssignmentUnresolved": [({}, 901)]})
test("独立 rcd 业务快照失效时保留未知", base(valid=False) + rcd_ages,
     {"DataFluxRCDAssignmentUnresolved": []})
test("独立 rcd 等待仍在阈值内", base() + [series("dataflux_rcd_oldest_unresolved_assignment_seconds", 900)],
     {"DataFluxRCDAssignmentUnresolved": []})
test("新鲜但业务有效性为零", base(valid=False), {"DataFluxBusinessObservationInvalidWarning": [({}, 1)]})
test("业务开关误关闭不可漏报", [series("up", 1), series("dataflux_metrics_collector_enabled", 0, {"collector": "business"})], {"DataFluxBusinessObservationInvalidWarning": [({}, 1)]})
test("库存不采用30秒新鲜度", [series("up", 1), series("dataflux_metrics_collector_enabled", 1, {"collector": "task_inventory"}),
    series("dataflux_metrics_snapshot_last_success_timestamp_seconds", 480, {"collector": "task_inventory"}), series("dataflux_task_inventory_valid", 1)], {"DataFluxInventoryUnavailable": []})
worker = {"worker_id": "worker-1", "region": "idc", "worker_url": "https://dataflux.example/#/workers/worker-1", "ip_address": "10.0.0.1"}
offline = [series("dataflux_worker_connected", 0, worker), series("dataflux_worker_scheduling_state", 1, {**worker, "state": "enabled"})]
test("正常新鲜快照中的离线Worker", base("worker") + offline, {"DataFluxWorkerOffline": [(worker, 0)]})
# 滚动升级窗口内旧版 Server 序列不带 worker_url/ip_address；表达式按缺失标签退化仍能触发，不漏报
bare_worker = {"worker_id": "worker-2", "region": "idc"}
bare_offline = [series("dataflux_worker_connected", 0, bare_worker), series("dataflux_worker_scheduling_state", 1, {**bare_worker, "state": "enabled"})]
test("未配置链接时离线告警仍按基础身份触发", base("worker") + bare_offline,
    {"DataFluxWorkerOffline": [(bare_worker, 0)]})
test("备用节点旧Worker快照不可参与", base("worker") + [series("dataflux_worker_connected", 1, worker)] + [
    series("up", 1, {"instance": "standby:9091", "pod": "standby"}),
    series("dataflux_worker_connected", 0, {**worker, "instance": "standby:9091", "pod": "standby"}),
    series("dataflux_worker_scheduling_state", 1, {**worker, "state": "enabled", "instance": "standby:9091", "pod": "standby"}),
    series("dataflux_metrics_collector_enabled", 0, {"collector": "worker", "instance": "standby:9091", "pod": "standby"}),
], {"DataFluxWorkerOffline": []})
test("旧快照不能启动离线告警", [series("up", 1), series("dataflux_metrics_collector_enabled", 1, {"collector": "worker"}),
    series("dataflux_metrics_snapshot_last_success_timestamp_seconds", 300, {"collector": "worker"})] + offline,
    {"DataFluxWorkerOffline": [], "DataFluxWorkerCollectorUnavailable": [({}, 1)]})
task = {"task_id": "task-1", "execution_id": "execution-1", "region": "idc", "task_type": "sync", "task_url": "/tasks/task-1", "owner_display_name": "张三"}
test("不可观测不能被报为可观测停滞", base() + [series("dataflux_task_no_progress_observable_seconds", 2000, {**task, "phase": "transferring"}),
    series("dataflux_task_execution_observable", 0, {**task, "phase": "transferring", "task_name": "同步测试"}),
    series("dataflux_task_execution_unobservable_seconds", 1900, {**task, "reason": "shard_unknown"})],
    {"DataFluxTaskExecutionStalled": [], "DataFluxTaskUnobservableTooLong": [({"task_id": "task-1", "execution_id": "execution-1", "task_url": "/tasks/task-1", "owner_display_name": "张三"}, 1900)]})
test("可观测停滞", base() + [series("dataflux_task_no_progress_observable_seconds", 1900, {**task, "phase": "verifying"}),
    series("dataflux_task_execution_observable", 1, {**task, "phase": "verifying", "task_name": "同步测试"})],
    {"DataFluxTaskExecutionStalled": [({"task_id": "task-1", "execution_id": "execution-1", "task_url": "/tasks/task-1", "owner_display_name": "张三"}, 1900)]})
test("业务失效不报排队异常", base(valid=False) + [series("dataflux_task_queue_wait_seconds", 2000, {"task_id": "task-1", "queue_id": "queue-1", "task_url": "/tasks/task-1", "owner_display_name": "张三"})], {"DataFluxTaskQueueTooLong": []})
test("失败事件跨Pod和可变姓名仅保留一次", [
    series("dataflux_task_execution_failure_timestamp_seconds", 550, {**task, "owner_display_name": "旧名字", "phase": "importing"}),
    series("dataflux_task_execution_failure_timestamp_seconds", 550, {**task, "instance": "old:9091", "pod": "old", "owner_display_name": "新名字", "phase": "transferring"}),
], {"DataFluxTaskExecutionFailed": [({"task_id": "task-1", "execution_id": "execution-1", "task_url": "/tasks/task-1"}, 550)]})
test("失败事件拒绝未来及窗口外时间", [series("dataflux_task_execution_failure_timestamp_seconds", 1000, task),
    series("dataflux_task_execution_failure_timestamp_seconds", -100000, {**task, "execution_id": "old"})], {"DataFluxTaskExecutionFailed": []})
test("区域无Worker必须有显式零", base() + [series("dataflux_region_due_tasks", 2, {"region": "idc", "task_type": "sync"})], {"DataFluxRegionWithoutEligibleWorkers": []})
test("区域资格数不重复相加", base() + [series("dataflux_region_due_tasks", 2, {"region": "idc", "task_type": "sync"}),
    series("dataflux_region_due_tasks", 1, {"region": "idc", "task_type": "landing"}), series("dataflux_region_eligible_workers", 0, {"region": "idc"})],
    {"DataFluxRegionWithoutEligibleWorkers": [({"region": "idc"}, 3)]})
resource = base("worker") + [series("dataflux_worker_connected", 1, worker), series("dataflux_worker_resource_protocol_supported", 1, worker),
    series("dataflux_worker_resource_sample_state", 1, {**worker, "state": "fresh"})]
filesystem = {**worker, "filesystem_id": "fs-1", "read_only": "false", "path": "/", "role": "root"}
remote_fs = {**worker, "filesystem_id": "fs-2", "read_only": "false", "path": "/data/remote", "role": "remote"}
test("容量零不得产生满盘告警", resource + [series("dataflux_worker_filesystem_capacity_bytes", 0, filesystem),
    series("dataflux_worker_filesystem_available_bytes", 0, filesystem), series("dataflux_worker_filesystem_available", 1, filesystem)],
    {"DataFluxWorkerFilesystemFullCritical": []})
test("逐文件系统满盘", resource + [series("dataflux_worker_filesystem_capacity_bytes", 100, filesystem),
    series("dataflux_worker_filesystem_available_bytes", 2, filesystem), series("dataflux_worker_filesystem_available", 1, filesystem)],
    {"DataFluxWorkerFilesystemFullCritical": [({**worker, "filesystem_id": "fs-1"}, 0.98)]})
test("remote挂载盘满不告警仅看系统盘", resource + [series("dataflux_worker_filesystem_capacity_bytes", 100, remote_fs),
    series("dataflux_worker_filesystem_available_bytes", 0, remote_fs), series("dataflux_worker_filesystem_available", 1, remote_fs)],
    {"DataFluxWorkerFilesystemFullCritical": []})
cpu_domain = series("dataflux_worker_resource_domain_state", 1, {**worker, "domain": "cpu", "state": "available"})
test("CPU与主机负载过载", resource + [cpu_domain,
    series("dataflux_worker_cpu_utilization_ratio", 0.95, worker),
    series("dataflux_worker_cpu_capacity_cores", 2, worker),
    series("dataflux_worker_host_load1", 5, worker)],
    {"DataFluxWorkerCPUHigh": [(worker, 0.95)], "DataFluxWorkerLoadHigh": [(worker, 2.5)]})
test("CPU资源域不可用不评估单项告警", resource + [series("dataflux_worker_cpu_utilization_ratio", 0.95, worker)],
    {"DataFluxWorkerCPUHigh": []})
test("核数未知不评估主机负载", resource + [cpu_domain, series("dataflux_worker_host_load1", 100, worker)],
    {"DataFluxWorkerLoadHigh": []})
test("没有请求不触发错误率", [], {"DataFluxHTTPServerErrorRate": [], "DataFluxHTTPP95Slow": []})
# P95 次数门槛会漏掉低频超长查询；新规则按 30 秒桶差判断，只要窗口内出现过就触发。
pg_long = {"pod": "primary", "database": "postgres", "pool": "business", "operation": "select"}
pg_long_slow = [
    series("dataflux_database_operation_duration_seconds_bucket", "0+1x40", {**pg_long, "le": "+Inf"}),
    series("dataflux_database_operation_duration_seconds_bucket", "0x40", {**pg_long, "le": "30"}),
]
test("高频超长Postgres操作触发", pg_long_slow, {"DataFluxPostgresLongOperation": [(pg_long, 40)]})
test("单次超长Postgres操作也触发", [
    series("dataflux_database_operation_duration_seconds_bucket", "0x20 1x20", {**pg_long, "le": "+Inf"}),
    series("dataflux_database_operation_duration_seconds_bucket", "0x40", {**pg_long, "le": "30"}),
], {"DataFluxPostgresLongOperation": [(pg_long, 1)]})
test("未超过30秒的Postgres操作不触发", [
    series("dataflux_database_operation_duration_seconds_bucket", "0+1x40", {**pg_long, "le": "+Inf"}),
    series("dataflux_database_operation_duration_seconds_bucket", "0+1x40", {**pg_long, "le": "30"}),
], {"DataFluxPostgresLongOperation": []})
# 进程重启让两个桶同时归零；increase 要按计数器重置处理，重置后出现一次 >30s 仍触发。
test("计数器重置后仍触发", [
    series("dataflux_database_operation_duration_seconds_bucket", "5000 5001x10 0 1x28", {**pg_long, "le": "+Inf"}),
    series("dataflux_database_operation_duration_seconds_bucket", "4000 4000x10 0 0x28", {**pg_long, "le": "30"}),
], {"DataFluxPostgresLongOperation": [(pg_long, 1)]})
pg_with = {"pod": "primary", "database": "postgres", "pool": "inventory", "operation": "with"}
test("超长with操作同样覆盖", [
    series("dataflux_database_operation_duration_seconds_bucket", "0+1x40", {**pg_with, "le": "+Inf"}),
    series("dataflux_database_operation_duration_seconds_bucket", "0x40", {**pg_with, "le": "30"}),
], {"DataFluxPostgresLongOperation": [(pg_with, 40)]})
test("备用节点依赖完成时间零不误报", [series("up", 1), series("dataflux_observation_projection_enabled", 0),
    series("dataflux_dependency_check_last_completed_timestamp_seconds", 0, {"dependency": "postgres"})],
    {"DataFluxDependencyCheckStoppedPostgres": [], "DataFluxDependencyUnavailableWarning": []})
test("隔离事件需要当前归并状态", [series("up", 1), series("dataflux_observation_projection_enabled", 1),
    series("dataflux_observation_projection_last_success_timestamp_seconds", "0+15x40"), series("dataflux_observation_events_quarantined", 1)],
    {"DataFluxObservationEventQuarantined": [({}, 1)]})

def ksm(name, value, extra=None):
    # KSM 序列真实环境自带 cluster 标签，表达式不匹配它也能选中
    return {"series": name + labels({**ENV, "cluster": "cluster-a", "service": "kube-state-metrics", **(extra or {})}), "values": str(value) + "x40"}

# 覆盖 kube-state-metrics 未暴露 owner_is_controller 标签的情况
ksm_sources = [ksm("kube_deployment_spec_replicas", 2, {"deployment": "dataflux-server"}),
    ksm("kube_deployment_status_replicas_available", 1, {"deployment": "dataflux-server"}),
    ksm("kube_replicaset_owner", 1, {"replicaset": "replicaset-1", "owner_kind": "Deployment", "owner_name": "dataflux-server"})]
for pod in ["primary", "standby"]:
    ksm_sources.extend([ksm("kube_pod_owner", 1, {"pod": pod, "owner_kind": "ReplicaSet", "owner_name": "replicaset-1"}),
                        ksm("kube_pod_container_status_running", 1, {"pod": pod, "container": "dataflux-server"})])
test("主备正常两个Running一个available不能报冗余不足", ksm_sources,
    {"DataFluxServiceUnavailable": [], "DataFluxHARedundancyLow": [], "DataFluxMultipleAvailableReplicas": []})
# 兼容暴露 owner_is_controller 标签的 KSM 版本：true 计入、false 排除
labeled_sources = [ksm("kube_deployment_spec_replicas", 2, {"deployment": "dataflux-server"}),
    ksm("kube_replicaset_owner", 1, {"replicaset": "replicaset-1", "owner_kind": "Deployment", "owner_name": "dataflux-server", "owner_is_controller": "true"}),
    ksm("kube_pod_owner", 1, {"pod": "primary", "owner_kind": "ReplicaSet", "owner_name": "replicaset-1", "owner_is_controller": "true"}),
    ksm("kube_pod_owner", 1, {"pod": "standby", "owner_kind": "ReplicaSet", "owner_name": "replicaset-1", "owner_is_controller": "false"}),
    ksm("kube_pod_container_status_running", 1, {"pod": "primary", "container": "dataflux-server"}),
    ksm("kube_pod_container_status_running", 1, {"pod": "standby", "container": "dataflux-server"})]
test("带owner_is_controller标签的KSM版本排除非controller所属", labeled_sources,
    {"DataFluxHARedundancyLow": [({}, 1)]})
test("KSM缺失不伪造业务服务中断", [], {"DataFluxServiceUnavailable": [], "DataFluxKSMDeploymentSignalsMissing": [({}, 1)]})
# 另一个集群的序列（不同 cluster 标签值，如另一数据源的镜像数据混入时）
other_cluster = "cluster-b"
other_cluster_ksm = [ksm("kube_deployment_spec_replicas", 2, {"deployment": "dataflux-server", "cluster": other_cluster}),
    ksm("kube_deployment_status_replicas_available", 1, {"deployment": "dataflux-server", "cluster": other_cluster}),
    ksm("kube_replicaset_owner", 1, {"replicaset": "replicaset-1", "owner_kind": "Deployment", "owner_name": "dataflux-server", "cluster": other_cluster})]
for pod in ["primary", "standby"]:
    other_cluster_ksm.extend([ksm("kube_pod_owner", 1, {"pod": pod, "owner_kind": "ReplicaSet", "owner_name": "replicaset-1", "cluster": other_cluster}),
                       ksm("kube_pod_container_status_running", 1, {"pod": pod, "container": "dataflux-server", "cluster": other_cluster})])
other_cluster_up = [series("up", 1, {"cluster": other_cluster, "instance": "primary:9091", "pod": "primary"})]
# 序列携带任意 cluster 标签值（如另一个集群名）均不受表达式约束，按数据源隔离评估
test("序列携带任意cluster标签值均不影响评估", other_cluster_ksm + other_cluster_up,
    {"DataFluxServiceUnavailable": [], "DataFluxHARedundancyLow": [], "DataFluxMetricsUnavailableWarning": []})
test("已知零可用副本", [ksm("kube_deployment_spec_replicas", 2, {"deployment": "dataflux-server"}),
    ksm("kube_deployment_status_replicas_available", 0, {"deployment": "dataflux-server"})], {"DataFluxServiceUnavailable": [({}, 0)]})

rule = RULES["DataFluxMetricsUnavailableWarning"]
TESTS.append({"name": "告警持续时间和静态身份", "interval": "15s", "input_series": [], "alert_rule_test": [
    {"eval_time": "1m", "alertname": rule["alert"], "exp_alerts": []},
    {"eval_time": "2m", "alertname": rule["alert"], "exp_alerts": [{"exp_labels": {**ENV, **rule["labels"]}, "exp_annotations": {**rule["annotations"], "notification_mode": "state_valid_recovery_required"}}]},
]})
config = {"rule_files": ["../rules/core.yaml", "../rules/optional.yaml", "../rules/drmlp.yaml"], "evaluation_interval": "15s", "tests": TESTS}
content = GENERATOR["dump_yaml"](config) + "\n"
parser = argparse.ArgumentParser(description="Generate Prometheus alert regression fixtures")
parser.add_argument("--check", action="store_true")
options = parser.parse_args()
target = ROOT / "alerts.test.yaml"
if options.check:
    if not target.exists() or target.read_text() != content:
        raise SystemExit("Test fixtures are outdated")
else:
    target.write_text(content)
print(f'{len(TESTS)} test scenarios {"verified" if options.check else "generated"}')
