#!/usr/bin/env python3
import json
import copy
import re
from html import escape
from pathlib import Path


ROOT = Path(__file__).resolve().parent
DATASOURCE = {"type": "prometheus", "uid": "${datasource}"}
TARGET_KEYS = "cluster,environment,namespace,job,instance"
WORKER_KEYS = "worker_id,region"
EXECUTION_KEYS = "execution_id,task_id,task_url,region,task_type,source_region,destination_region,owner,owner_display_name"
SCOPE = 'cluster="${cluster}",namespace="${namespace}",job="${job}"'
REGION = 'region=~"${region}"'
TASK = REGION + ',task_type=~"${task_type}"'
SELECTION_SCOPE = ',cluster="${selected_cluster}"'
WORKER_FILTER = REGION + ',worker_id=~"${worker_id}",worker_id!=""'
SELECTED_EXECUTION = TASK + ',execution_id="${selected_execution_id}",execution_id!=""' + SELECTION_SCOPE
BASE_LINK_SCOPE = '${datasource:queryparam}&from=${__from}&to=${__to}'
LINK_SCOPE = BASE_LINK_SCOPE
SELECTION_PARAMS = '&var-selected_cluster=${cluster:percentencode}'
CLEAR_SELECTION_PARAMS = '&var-selected_cluster='
TITLES = {
    "dataflux-home": "DataFlux Home",
    "dataflux-overview": "DataFlux Business Overview & Task Details",
    "dataflux-worker-resources": "DataFlux Worker Resources",
    "dataflux-task-operations": "DataFlux Task Operations / 任务与分片",
    "dataflux-server-health": "DataFlux Server Insight",
}


def metric(name, extra=""):
    return f'{name}{{{SCOPE}{"," + extra if extra else ""}}}'


def fresh(collector):
    enabled = metric("dataflux_metrics_collector_enabled", f'collector="{collector}"')
    timestamp = metric("dataflux_metrics_snapshot_last_success_timestamp_seconds", f'collector="{collector}"')
    max_age = 150 if collector == "task_inventory" else 30
    conditions = [f"({enabled} == 1)", f"({timestamp} > 0)",
                  f"((time() - {timestamp}) >= 0)", f"((time() - {timestamp}) <= {max_age})",
                  f'({metric("up")} == 1)']
    if collector == "business":
        conditions.append(f'({metric("dataflux_business_observation_valid")} == 1)')
    if collector == "task_inventory":
        conditions.append(f'({metric("dataflux_task_inventory_valid")} == 1)')
    return "(" + f" and on({TARGET_KEYS}) ".join(conditions) + ")"


def current(name, extra="", collector="business"):
    return f'({metric(name, extra)} and on({TARGET_KEYS}) {fresh(collector)})'


def stable(expression, keys):
    return f"max by({keys}) ({expression})"


def business(name, extra=TASK, keys="region,task_type"):
    collector = "task_inventory" if name in ("tasks", "tasks_by_owner", "task_inventory_transferred_bytes") else "business"
    return stable(current("dataflux_" + name, extra, collector), keys)


def worker(name, extra=REGION, keys=WORKER_KEYS, collector="worker"):
    return stable(current("dataflux_worker_" + name, extra, collector), keys)


def resource(name, extra=WORKER_FILTER, keys=WORKER_KEYS, domain=None):
    expression = current("dataflux_worker_" + name, extra, "worker")
    for gate in [metric("dataflux_worker_connected", REGION) + " == 1",
                 metric("dataflux_worker_resource_sample_state", REGION + ',state="fresh"') + " == 1"]:
        expression = f"({expression} and on({TARGET_KEYS},{WORKER_KEYS}) ({gate}))"
    if domain:
        gate = metric("dataflux_worker_resource_domain_state", REGION + f',domain="{domain}",state="available"')
        expression = f"({expression} and on({TARGET_KEYS},{WORKER_KEYS}) ({gate} == 1))"
    return stable(expression, keys)


def with_worker_ip(expression, extra=WORKER_FILTER):
    keys = WORKER_KEYS + ",ip_address"
    metadata = " or ".join(worker(name, extra, keys) for name in (
        "network_interface_available", "block_device_available", "filesystem_available"))
    metadata = f'topk by({WORKER_KEYS}) (1, {stable(metadata, keys)})'
    enriched = (f'(({expression} * on({WORKER_KEYS}) group_left(ip_address) (0 * {metadata} + 1)) '
                f'or on({WORKER_KEYS}) {expression})')
    return f'label_replace({enriched}, "ip_address", "IP 未知", "ip_address", "^$")'


def total_worker_resource(domain, extra):
    online = f'({worker("connected", extra)} == 1)'
    if domain != "filesystem":
        used_name, capacity_name = {
            "cpu": ("cpu_usage_cores", "cpu_capacity_cores"),
            "memory": ("memory_usage_bytes", "memory_capacity_bytes"),
        }[domain]
        used = resource(used_name, extra, domain=domain)
        capacity = f'({resource(capacity_name, extra, domain=domain)} > 0)'
        paired_used = f'({used} and on({WORKER_KEYS}) {capacity})'
        paired_capacity = f'({capacity} and on({WORKER_KEYS}) {used})'
        complete = f'(count({paired_used}) == count({online}))'
        return f'((sum({paired_used}) / sum({paired_capacity})) and on() {complete})'
    keys = WORKER_KEYS + ",filesystem_id,capacity_id"
    filesystem_filter = extra + ',capacity_id!=""'
    used = resource("filesystem_used_bytes", filesystem_filter, keys, domain=domain)
    capacity = f'({resource("filesystem_capacity_bytes", filesystem_filter, keys, domain=domain)} > 0)'
    paired_used = f'({used} and on({keys}) {capacity})'
    paired_capacity = f'({capacity} and on({keys}) {used})'
    confirmed = resource("filesystem_capacity_complete", extra, domain=domain)
    complete = f'(count({confirmed} == 1) == count({online}))'
    inconsistent = f'(min by(capacity_id) ({capacity}) != max by(capacity_id) ({capacity}))'
    numerator = f'sum(max by(capacity_id) ({paired_used}))'
    denominator = f'sum(max by(capacity_id) ({paired_capacity}))'
    return f'((({numerator} / {denominator}) and on() {complete}) unless on() (count({inconsistent}) > 0))'


def speed(kind, extra, keys):
    observable = metric(f"dataflux_{kind}_transfer_speed_observable", extra)
    return stable(f'({current(f"dataflux_{kind}_transfer_speed_bytes_per_second", extra)} '
                  f'and on({TARGET_KEYS},{keys}) ({observable} == 1))', keys)


def detail(name, extra=SELECTED_EXECUTION, additional=""):
    return business(name, extra, EXECUTION_KEYS + ("," + additional if additional else ""))


def age(name, extra=""):
    timestamp = metric(name, extra)
    return f"((time() - {timestamp}) and ({timestamp} > 0))"


def rollup_rate(name, extra, keys):
    return f'sum by({keys}) (rate({metric("dataflux_" + name, extra)}[$__rate_interval]))'


def duration(quantile):
    buckets = rollup_rate("task_execution_duration_seconds_bucket", TASK + ',result="success"', "le,region,task_type")
    count = rollup_rate("task_execution_duration_seconds_count", TASK + ',result="success"', "region,task_type")
    return f"(histogram_quantile({quantile}, {buckets}) and on(region,task_type) ({count} > 0))"


def variable(name, query=None, multi=False, default=None, hidden=False, kind="query", regex=""):
    result = {"name": name, "label": name, "type": kind, "hide": 2 if hidden else 0,
              "skipUrlSync": False, "current": {"text": default or "", "value": default or ""}}
    if kind == "query":
        result.update({"datasource": DATASOURCE, "query": {"query": query, "refId": name},
                       "definition": query, "refresh": 1, "sort": 1, "regex": regex,
                       "multi": multi, "includeAll": multi, "allValue": ".*" if multi else None,
                       "options": []})
        if multi:
            result["current"] = {"text": "All", "value": "$__all"}
    elif kind == "textbox":
        result["query"] = default or ""
        result["options"] = [{"text": default or "", "value": default or "", "selected": True}]
    return result


def variables(kind):
    values = [variable("datasource", kind="datasource")]
    values[0].update({"query": "prometheus", "refresh": 1, "regex": "", "options": [],
                      "current": {}, "label": "数据源"})
    values += [variable("cluster", kind="textbox", default=""),
               variable("job", kind="textbox", default="dataflux-metrics"),
               variable("environment", 'label_values(up{cluster="${cluster}",job="${job}"}, environment)', default=""),
               variable("namespace", 'label_values(up{cluster="${cluster}",job="${job}",environment="${environment}"}, namespace)', default="dataflux")]
    if kind != "server":
        regions = f'query_result(count by(region) ({metric("dataflux_region_due_tasks")} or {metric("dataflux_worker_connected")}))'
        values.append(variable("region", regions, True, regex='/region="([^"]+)"/'))
    if kind in ("overview", "tasks"):
        values.append(variable("task_type", f'label_values({metric("dataflux_task_executions")}, task_type)', True))
    if kind == "workers":
        values += [variable("worker_id", f'label_values({metric("dataflux_worker_connected", REGION)}, worker_id)', True),
                   variable("selected_worker_id", kind="textbox", hidden=True)]
    if kind == "tasks":
        values.append(variable("selected_execution_id", kind="textbox", hidden=True))
    if kind in ("workers", "tasks"):
        values += [variable("selected_" + name, kind="textbox", hidden=True) for name in ("cluster", "environment", "namespace")]
    if kind == "server":
        values += [variable("pod", f'label_values({metric("up")}, pod)', True),
                   variable("ksm_service", kind="textbox", default="kube-state-metrics"),
                   variable("server_deployment", kind="textbox", default="dataflux-server"),
                   variable("server_container", kind="textbox", default="dataflux-server"),
                   variable("agent_statefulset", kind="textbox", default="dataflux-worker-.*"),
                   variable("agent_daemonset", kind="textbox", default="dataflux-agent")]
    return values


def link(title, uid, parameter="", selected=False):
    destination = "dataflux-overview" if uid == "dataflux-task-operations" else uid
    return {"title": title, "url": f"/d/{destination}?{LINK_SCOPE}{parameter}", "targetBlank": False}


class Dashboard:
    def __init__(self, uid, kind):
        self.position_y = 0
        self.panels = []
        self.model = {"id": None, "uid": uid, "title": TITLES[uid], "schemaVersion": 40,
                      "version": 1, "editable": False, "style": "dark", "timezone": "browser",
                      "tags": ["dataflux"], "refresh": "",
                      "time": {"from": "now-6h", "to": "now"}, "timepicker": {},
                      "annotations": {"list": []}, "templating": {"list": variables(kind)},
                      "links": [{"title": title, "type": "link", "url": f'/d/{other}?{BASE_LINK_SCOPE if kind == "server" else LINK_SCOPE}',
                                 "keepTime": True, "includeVars": False} for other, title in TITLES.items()],
                      "panels": self.panels}

    def panel(self, title, expressions=None, kind="stat", unit="short", height=5, width=24,
              left=0, same_row=False, description="", labels=None, overrides=None, thresholds=None):
        panel = {"id": len(self.panels) + 1, "title": title, "type": kind,
                 "gridPos": {"x": left, "y": self.position_y, "w": width, "h": height},
                 "description": description, "datasource": DATASOURCE,
                 "fieldConfig": {"defaults": {"unit": unit, "noValue": "N/A",
                                              "color": {"mode": "palette-classic"},
                                              "thresholds": {"mode": "absolute", "steps": [{"color": "blue", "value": None}]}},
                                 "overrides": overrides or []},
                 "options": {}}
        if thresholds:
            panel["fieldConfig"]["defaults"]["thresholds"]["steps"] = thresholds
            panel["fieldConfig"]["defaults"]["color"] = {"mode": "thresholds"}
        if expressions:
            if isinstance(expressions, str):
                expressions = [expressions]
            panel["targets"] = [{"refId": chr(65 + index), "expr": expression,
                                 "datasource": DATASOURCE, "editorMode": "code", "interval": "15s",
                                 "format": "table" if kind == "table" else "time_series",
                                 "instant": kind not in ("timeseries", "state-timeline"),
                                 "range": kind in ("timeseries", "state-timeline"),
                                 "interval": "30s",
                                 "legendFormat": labels[index] if labels else "{{region}} {{worker_id}} {{state}} {{result}} {{pod}} {{collector}} {{dependency}}"}
                                for index, expression in enumerate(expressions)]
        if kind in ("stat", "gauge"):
            panel["options"] = {"reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""},
                                "orientation": "auto", "textMode": "auto", "colorMode": "value", "graphMode": "none"}
        if kind == "timeseries":
            panel["options"] = {"legend": {"displayMode": "table", "placement": "bottom", "calcs": ["lastNotNull"]},
                                "tooltip": {"mode": "multi", "sort": "desc"}}
            # 所有时间序列曲线统一跨空值连接（Always）：稀疏采样或短暂断线的序列
            # 在断开模式下孤立点不可见，连接后更可读。数值语义不变——缺失样本仍
            # 不补零，连接线不代表该时段真实值，图例统计仍只算有效采样点。
            panel["fieldConfig"]["defaults"]["custom"] = {"drawStyle": "line", "lineWidth": 1,
                                                          "fillOpacity": 8, "spanNulls": True, "showPoints": "never"}
        if kind == "table":
            panel["options"] = {"showHeader": True, "cellHeight": "sm", "enablePagination": True,
                                "footer": {"show": False}}
            panel["fieldConfig"]["defaults"]["custom"] = {"filterable": True}
        self.panels.append(panel)
        if not same_row:
            self.position_y += height
        return panel

    def row(self, title):
        panel = self.panel(title, kind="row", height=1)
        panel.update({"collapsed": False, "panels": []})
        panel.pop("fieldConfig")
        panel.pop("datasource")

    def text(self, title, content):
        panel = self.panel(title, kind="text", height=3)
        panel.pop("datasource")
        panel["options"] = {"mode": "markdown", "content": content}

    def stats(self, items):
        width = 24 // len(items)
        for index, (title, expression, unit) in enumerate(items):
            self.panel(title, expression, unit=unit, width=width, left=index * width, same_row=index < len(items) - 1)

    def table(self, title, columns, key, identity, description="", sort=None, links=None, extra_overrides=None):
        identity = [name for name in identity if name != "owner"]
        expressions = [expression if index == 0 else stable(expression, key)
                       for index, (label, expression, unit) in enumerate(columns)]
        overrides = [{"matcher": {"id": "byName", "options": label},
                      "properties": [{"id": "unit", "value": unit}]} for label, expression, unit in columns]
        for name, items in (links or {}).items():
            overrides.append({"matcher": {"id": "byName", "options": name}, "properties": [{"id": "links", "value": items}]})
            if name == "task_id":
                overrides[-1]["properties"].append({"id": "custom.cellOptions", "value": {"type": "auto"}})
        overrides.append({"matcher": {"id": "byName", "options": "task_url"},
                          "properties": [{"id": "custom.hidden", "value": True}]})
        panel = self.panel(title, expressions, kind="table", height=9, description=description,
                           overrides=overrides + (extra_overrides or []))
        names = {f"Value #{chr(65 + index)}": label for index, (label, _, _) in enumerate(columns)}
        if len(columns) == 1:
            names["Value"] = columns[0][0]
        if "owner_display_name" in identity:
            names["owner_display_name"] = "创建者"
            panel["description"] += "创建者使用owner_display_name；未提供姓名时显示未知，不以IAM编号代替姓名。"
            panel["fieldConfig"]["overrides"].append({"matcher": {"id": "byName", "options": "创建者"}, "properties": [
                {"id": "noValue", "value": "未知"},
                {"id": "mappings", "value": [{"type": "value", "options": {"": {"text": "未知"}}}]}]})
        pattern = "^(" + "|".join(identity + [key]) + "|Value.*)$"
        panel["transformations"] = []
        if len(columns) > 1:
            panel["transformations"].append({"id": "joinByField", "options": {"byField": key, "mode": "outer"}})
        panel["transformations"] += [
            {"id": "filterFieldsByName", "options": {"include": {"pattern": pattern}}},
            {"id": "organize", "options": {"renameByName": names, "excludeByName": {"row_key": True},
                                            "indexByName": {name: index for index, name in enumerate(identity + [key] + list(names))}}}]
        if sort:
            panel["options"]["sortBy"] = [{"displayName": sort, "desc": True}]
        return panel

    def write(self):
        path = ROOT / "dashboards" / (self.model["uid"] + ".json")
        path.write_text(json.dumps(self.model, ensure_ascii=False, indent=2) + "\n")


def trust(dashboard):
    dashboard.row("01 · 数据可信度 / 主备分别展示，0 不等于缺失")
    dashboard.panel("采集目标 up · 按 Pod", metric("up"), labels=["{{pod}}"], width=8, same_row=True)
    dashboard.panel("Collector 启用 · 主节点且配置开启", metric("dataflux_metrics_collector_enabled"),
                    labels=["{{pod}} / {{collector}}"], width=8, left=8, same_row=True)
    dashboard.panel("业务观测 valid · 1 才可用于当前业务判断", metric("dataflux_business_observation_valid"),
                    labels=["{{pod}}"], width=8, left=16)
    dashboard.panel("Worker / Business 快照年龄 · 展示门槛 30s", age("dataflux_metrics_snapshot_last_success_timestamp_seconds"),
                    unit="s", labels=["{{pod}} / {{collector}}"], description="按collector展示原始快照年龄；worker/business业务展示门槛为30秒，task_inventory库存展示门槛为150秒。时间戳=0表示尚未成功采集，年龄显示N/A；备节点collector=0不表示Worker离线。负年龄表示时钟异常。")


def detail_warning(dashboard):
    dashboard.panel("明细遗漏 · 按 kind（最后成功快照，需结合上方年龄/valid）", metric("dataflux_business_metrics_detail_series_dropped"),
                    labels=["{{kind}} / {{pod}}"], description="值是系列数，不是任务数。当前上限20000；业务无效时只表示最后成功快照，不能视为当前覆盖。")


def task_links():
    return {"task_id": [{"title": "打开 DataFlux 任务", "url": "${__data.fields.task_url:raw}", "targetBlank": True}],
            "execution_id": [link("查看本次执行", "dataflux-task-operations",
                                   "&var-selected_execution_id=${__data.fields.execution_id:percentencode}" + SELECTION_PARAMS, True)]}


def worker_speed(extra=REGION):
    return speed("worker", extra, WORKER_KEYS)


def unknown_workers(extra=REGION):
    return f'sum({worker("transfer_speed_observable", extra, collector="business")} == bool 0)'


def overview():
    dashboard = Dashboard("dataflux-overview", "overview")
    trust(dashboard)
    dashboard.text("阅读顺序", "**可信度 → 排队/等待 → 区域容量 → 对象下钻。** 缺失为 N/A，不补零；已知速度小计与未知 Worker 数同时阅读。任务类型筛选不影响 Worker 速度。所有时间序列曲线统一跨空值连接（不补零）：连接线不代表该时段真实值，图例统计仅计有效采样点。")
    dashboard.row("02 · 当前摘要 / 完整汇总，不使用截断后的明细行数")
    active_executions = business("task_executions", TASK + ',state=~"importing|running"', "region,task_type,state")
    dashboard.stats([
        ("O01 · 在线 Worker", f'sum({worker("connected")})', "short"),
        ("O02 · 到期排队任务", f'sum({business("region_due_tasks")})', "short"),
        ("O03 · 导入/运行执行", f'sum({active_executions})', "short"),
        ("E07 · 执行中调度等待", f'sum({business("task_dispatch_waiting_executions")})', "short")])
    dashboard.stats([
        ("O04 · 任务失败 / 固定24h", f'sum({business("task_recent_failures")})', "short"),
        ("O05 · 已知速度小计", f"sum({worker_speed()})", "Bps"),
        ("O05 · 速度未知 Worker", unknown_workers(), "short"),
        ("O10 · Remote失败 / 固定24h", f'sum({business("remote_sync_recent_failures", REGION, "region")})', "short")])
    due = business("region_due_tasks")
    dashboard.table("O09 · 区域调度事实 → Task / Worker", [
        ("到期任务", f"sum by(region) ({due})", "short"),
        ("可用 Worker", business("region_eligible_workers", REGION, "region"), "short"),
        ("空闲基本槽位", business("region_available_worker_slots", REGION, "region"), "short")], "region", ["region"],
        "按 region 外连接，零 Worker 的排队区域仍可见。基本槽位不代表某一任务全部约束都满足。", links={"region": [
            link("区域任务", "dataflux-task-operations", "&var-region=${__data.fields.region:percentencode}"),
            link("区域 Worker", "dataflux-worker-resources", "&var-region=${__data.fields.region:percentencode}")]})
    dashboard.panel("O10 · 取消/删除仍未退出（全环境，不受 region/task_type 筛选）",
                    f'sum({business("task_canceling_executions", "", "region,task_type")})')
    detail_warning(dashboard)
    dashboard.row("03 · 趋势 / gauge 不做 rate；结果速率可能受切主影响")
    dashboard.panel("O07 · 各区域已知速度小计", f"sum by(region) ({worker_speed()})", "timeseries", "Bps", labels=["{{region}}"])
    dashboard.panel("O07 · 各区域速度未知 Worker", f'sum by(region) ({worker("transfer_speed_observable", collector="business")} == bool 0)', "timeseries", labels=["{{region}}"])
    dashboard.panel("O06 · 成功执行耗时 P95 / 滚动 $__rate_interval", duration(0.95), "timeseries", "s", labels=["{{region}} / {{task_type}}"])
    results(dashboard)
    dashboard.text("O08 · 服务与依赖", "抓取、collector启用、快照年龄和business valid见顶部。Deployment Running/期望副本、可用副本及依赖见 **DataFlux Server Insight**；Deployment可用副本不等于业务Service就绪端点数。")
    return dashboard


def results(dashboard):
    dashboard.panel("E04 · 任务终态结果速率 / 滚动 $__rate_interval", rollup_rate("task_executions_total", TASK, "region,task_type,result"),
                    "timeseries", "ops", description="先rate再聚合；切主双导出窗口可能产生短暂毛刺。归并/快照无效时结果可能尚未更新。", labels=["{{region}} / {{task_type}} / {{result}}"])
    dashboard.panel("E04 · Remote终态结果速率", rollup_rate("remote_sync_total", REGION, "region,result"), "timeseries", "ops", labels=["{{region}} / {{result}}"])
    duration_sum = rollup_rate("task_execution_duration_seconds_sum", TASK + ',result="success"', "region,task_type")
    duration_count = rollup_rate("task_execution_duration_seconds_count", TASK + ',result="success"', "region,task_type")
    dashboard.panel("E04 · 成功耗时 P50 / 平均 / P99（无样本 N/A）", [duration(0.5), f"(({duration_sum} / {duration_count}) and ({duration_count} > 0))", duration(0.99)],
                    "timeseries", "s", labels=["P50 {{region}} / {{task_type}}", "平均 {{region}} / {{task_type}}", "P99 {{region}} / {{task_type}}"])


def workers():
    dashboard = Dashboard("dataflux-worker-resources", "workers")
    trust(dashboard)
    worker_filter = WORKER_FILTER
    scheduling_enabled = worker("scheduling_state", worker_filter + ',state="enabled"')
    dashboard.stats([
        ("W01 · 在线 Worker", f'sum({worker("connected", worker_filter)})', "short"),
        ("可调度 Worker 数", f'sum({scheduling_enabled} * on({WORKER_KEYS}) {worker("connected", worker_filter)})', "short"),
        ("离线 Worker", f'sum(1 - {worker("connected", worker_filter)})', "short"),
        ("W02 · 速度可判断", f'sum({worker("transfer_speed_observable", worker_filter, collector="business")})', "short"),
        ("W03 · 速度未知", unknown_workers(worker_filter), "short"),
        ("W04 · 已知速度小计", f"sum({worker_speed(worker_filter)})", "Bps"),
        ("当前总传输分片数", f'sum({worker("transferring_shards", worker_filter, collector="business")})', "short")])
    dashboard.panels[-6]["description"] = "当前Region、Worker筛选范围内，在线且管理员调度开关开启的Worker数量。离线Worker不计入；不代表实时容量、资源健康、Remote或任务约束均满足。观测缺失时显示N/A，不补零。"
    dashboard.panels[-2]["description"] = "当前Region、Worker筛选范围内，速度可判断的Worker业务传输速度之和；未知速度不按0补齐，因此可能不是完整总吞吐。"
    dashboard.panels[-1]["description"] = "当前Region、Worker筛选范围内，各Worker传输分片数之和。按Worker、shard去重；统计传输类任务running、cancel_requested、stopping的attempt，包含已结束任务尚未退出的传输，不含排队、启动中和洞察任务；不要求速度样本有效，也不代表每个分片此刻都有字节流动。观测无效时显示N/A。"
    resource_specs = [
        ("cpu_utilization_ratio", "CPU 使用率", "cpu", "使用有效CPU核数除以有效CPU容量；容器环境按容器有效容量计算，不是宿主机总CPU使用率。"),
        ("memory_utilization_ratio", "内存使用率", "memory", "有效内存用量占有效内存容量的比例；容器环境按容器有效容量计算，不是宿主机内存使用率。"),
        ("filesystem_max_used_ratio", "文件系统使用率", "filesystem", "该Worker已观测文件系统的最高空间使用率，不是多个文件系统使用率之和或整体容量加权使用率。"),
    ]
    for domain, title, description in [
        ("cpu", "CPU 总使用率", "筛选范围内在线Worker的有效CPU使用核数之和除以有效CPU容量之和；按容量加权，不平均或相加各Worker百分比。容器为有效容器容量，裸金属为有效主机容量；同机多个Worker仍按各自有效资源视图计入，并非去重后的物理集群CPU。"),
        ("memory", "内存总使用率", "筛选范围内在线Worker的有效内存用量之和除以有效内存容量之和；容器为working set/有限内存限制，裸金属沿用有效资源口径。不同Worker按各自有效容量计入，不是去重后的物理主机内存。"),
        ("filesystem", "文件系统总使用率", "筛选范围内在线Worker的已观测文件系统，按可确认capacity_id去重后，以总占用空间除以总容量。占用空间为total-available，包含普通用户不可用的保留空间；相同身份采用最大占用量，容量不一致时显示N/A。文件系统身份以节点+本地设备或共享挂载源确认，不推测overlay等未知身份；不同共享导出名或设备别名不保证对应不同物理存储池。"),
    ]:
        panel = dashboard.panel(title, total_worker_resource(domain, worker_filter), "gauge", "percentunit",
                                description=description + "跟随顶部Region、Worker筛选，不依赖详情选中的单个Worker。离线Worker不参与；任一在线Worker缺少有效样本、资源域或容量时显示N/A，不发布不完整小计。",
                                labels=["整体使用率"])
        panel["fieldConfig"]["defaults"].update({"min": 0, "max": 1})
    connected = worker("connected", worker_filter)
    metadata_keys = WORKER_KEYS + ",ip_address,resource_environment"
    metadata = stable(f'{worker("network_interface_available", worker_filter, metadata_keys)} or '
                      f'{worker("block_device_available", worker_filter, metadata_keys)}', metadata_keys)
    metadata = f'topk by({WORKER_KEYS}) (1, {metadata})'
    connected = (f'(({connected} * on({WORKER_KEYS}) group_left(ip_address,resource_environment) '
                 f'(0 * {metadata} + 1)) or on({WORKER_KEYS}) {connected})')
    pressure = worker("resource_pressure_state", worker_filter, WORKER_KEYS + ",state") + " == 1"
    connected = (f'(({connected} * on({WORKER_KEYS}) group_left(pressure_state) '
                 f'label_replace({pressure}, "pressure_state", "$1", "state", "(.*)")) '
                 f'or on({WORKER_KEYS}) {connected})')
    identities = ["worker_id", "region", "ip_address", "resource_environment", "pressure_state"]
    mappings = {
        "在线状态": {"1": ("在线", "green"), "0": ("离线", "gray")},
        "调度状态": {"1": ("可调度", "green"), "0": ("不可调度", "yellow")},
        "部署方式": {"container": ("容器", "blue"), "bare_metal": ("裸金属", "purple"), "unknown": ("未知", "gray")},
        "资源压力": {"normal": ("正常", "green"), "high": ("偏高", "orange"), "critical": ("过高", "red"),
                  "recovering": ("恢复中", "orange"), "unknown": ("未知", "gray")},
    }
    rename = {"ip_address": "IP 地址", "resource_environment": "部署方式", "pressure_state": "资源压力"}
    columns = [("在线状态", connected, "short"),
               ("调度状态", scheduling_enabled, "short"),
               ("协议v2", worker("resource_protocol_supported", worker_filter), "bool")]
    columns += [("CPU", resource("cpu_utilization_ratio", worker_filter, domain="cpu"), "percentunit"),
                ("内存", resource("memory_utilization_ratio", worker_filter, domain="memory"), "percentunit"),
                ("文件系统", resource("filesystem_max_used_ratio", worker_filter, domain="filesystem"), "percentunit"),
                ("传输分片数", worker("transferring_shards", worker_filter, collector="business"), "short"),
                ("传输速度", worker_speed(worker_filter), "Bps")]
    columns = [(label, f'label_join({expression}, "row_key", "|", "worker_id", "region")', unit)
               for label, expression, unit in columns]
    overrides = [{"matcher": {"id": "byName", "options": name}, "properties": [
        {"id": "custom.cellOptions", "value": {"type": "color-text"}},
        {"id": "mappings", "value": [{"type": "value", "options": {
            value: {"text": text, "color": color} for value, (text, color) in entries.items()}}]},
        {"id": "noValue", "value": "未知"}]} for name, entries in mappings.items()]
    overrides += [{"matcher": {"id": "byName", "options": name}, "properties": [
        {"id": "custom.cellOptions", "value": {"type": "gauge", "mode": "basic", "valueDisplayMode": "text"}},
        {"id": "min", "value": 0}, {"id": "max", "value": 1},
        {"id": "color", "value": {"mode": "thresholds"}},
        {"id": "thresholds", "value": {"mode": "absolute", "steps": [
            {"color": "green", "value": None}, {"color": "yellow", "value": 0.8}, {"color": "red", "value": 0.9}]}},
        {"id": "noValue", "value": "N/A"}]} for name in ("CPU", "内存", "文件系统")]
    panel = dashboard.table("W05 · Worker列表 → 点击 worker_id 下钻", columns, "row_key", identities,
                    "在线表示Agent流已连接；调度状态表示管理员调度开关，并非实时容量或健康判断。IP与部署方式来自最近设备样本；容器蓝色、裸金属紫色，无设备身份时显示N/A，仍保留离线Worker。资源压力位于CPU左侧，直接展示Server的resource_pressure_state：正常绿色、偏高橙色、过高红色、恢复中橙色、未知灰色。Server综合考虑时间加权窗口、CPU与限流、内存、文件系统、磁盘、网络、绝对可用空间和恢复滞回；该列不按统一80%/90%重新计算，缺少压力观测时显示未知而不丢弃Worker行。CPU、内存、文件系统使用率以进度条显示：低于80%绿色，达到80%黄色，达到90%红色；文件系统为该Worker最满文件系统的使用率。资源和传输速度使用独立collector，仍检查快照、样本和资源域有效性；未知传输速度显示N/A，确认空闲显示0，不补造零值。采样诊断指标继续保留，仅不在列表单独展示。传输分片数为当前Worker的传输类任务running、cancel_requested、stopping分片数，按Worker、shard去重，不含排队、启动中和洞察任务；不要求速度样本有效，不保证此刻有字节流动。点击worker_id可在新标签页打开当前环境的DataFlux Worker详情，或将顶部Worker筛选切换为此节点。",
                    links={"worker_id": [
                        {"title": "打开 DataFlux Worker 详情", "url": "${worker_public_url:raw}/#/workers/${__data.fields.worker_id:percentencode}", "targetBlank": True},
                        link("选择此 Worker", "dataflux-worker-resources", "&${region:queryparam}&var-worker_id=${__data.fields.worker_id:percentencode}")]},
                    extra_overrides=overrides)
    panel["transformations"][-1]["options"]["renameByName"].update(rename)
    values = [f"Value #{chr(65 + index)}" for index in range(len(columns))]
    order = [name for name in identities if name != "pressure_state"] + ["row_key"] + values[:3] + ["pressure_state"] + values[3:]
    panel["transformations"][-1]["options"]["indexByName"] = {name: index for index, name in enumerate(order)}
    dashboard.row("03 · Worker 详情")
    dashboard.panel("Worker 传输分片数", worker("transferring_shards", worker_filter, collector="business"),
                    "timeseries", "short", labels=["{{worker_id}} / {{region}}"],
                    description="当前筛选范围内每个Worker的传输分片数趋势。统计传输类任务running、cancel_requested、stopping的attempt，按Worker、shard去重；包含取消中或任务已结束但仍未退出的传输，不含排队、启动中与洞察任务。有效空闲显示0，业务观测失效显示缺失；不以速度样本是否有效或是否大于0判断。")
    dashboard.panel("W06 · 所选Worker完整业务传输速度", speed("worker", worker_filter, WORKER_KEYS), "timeseries", "Bps", labels=["{{worker_id}} / {{region}}"],
                    description="按顶部Region、Worker筛选，分别展示每个Worker完整可观测的业务传输速度；多选不合并曲线，未知速度不补零。")
    for name, label, domain, description in resource_specs:
        panel = dashboard.panel(label, resource(name, domain=domain), "timeseries", "percentunit",
                                description=description + "跟随顶部Region、Worker筛选，分别展示各Worker历史趋势；缺失不补零。", labels=["{{worker_id}} / {{region}}"])
        panel["fieldConfig"]["defaults"].update({"min": 0, "max": 1})
    dashboard.panel("W07 · CPU 使用与容量", [resource("cpu_usage_cores", domain="cpu"), resource("cpu_capacity_cores", domain="cpu")], "timeseries", "short",
                    labels=["已使用 {{worker_id}} / {{region}}", "总量 {{worker_id}} / {{region}}"],
                    description="顶部Region、Worker筛选范围内，每个Worker的CPU使用核数与有效CPU容量；容器按有效容器容量，裸金属按有效主机容量，不合并不同Worker。缺失不补零。")
    dashboard.panel("W07 · 内存使用与容量", [resource("memory_usage_bytes", domain="memory"), resource("memory_capacity_bytes", domain="memory")], "timeseries", "bytes",
                    labels=["已使用 {{worker_id}} / {{region}}", "总量 {{worker_id}} / {{region}}"],
                    description="顶部Region、Worker筛选范围内，每个Worker的有效内存使用量与总量；容器为working set与有限内存限制，裸金属为有效主机内存视图，不是容器所在宿主机总内存。缺少有效容量或样本时不补零。")
    dashboard.panel("W07 · Host load1", resource("host_load1"), "timeseries", labels=["{{worker_id}} / {{region}}"],
                    description="顶部Region、Worker筛选范围内，各Worker可见的宿主机1分钟负载；不是CPU使用率，缺失不补零。")
    devices(dashboard, "block_device", "device_id", "W08", "disk")
    devices(dashboard, "network_interface", "interface_id", "W09", "network")
    return dashboard


def devices(dashboard, kind, identity, code, domain):
    dashboard.row(f"{code} · 所选Worker逐设备 / 设备IO不等于任务业务吞吐")
    prefix = "dataflux_worker_" + kind + "_"
    metadata = f"worker_id,region,node_uid,ip_address,resource_environment,cgroup_mode,{identity}"
    identity_keys = WORKER_KEYS + "," + identity

    def device(name, direction=None):
        extra = WORKER_FILTER + (f',direction="{direction}"' if direction else "")
        keys = identity_keys + ",ip_address"
        expression = resource(kind + "_" + name, extra, metadata, None)
        if name != "available":
            available = resource(kind + "_available", WORKER_FILTER, metadata, None)
            expression = f"({expression} and on({metadata}) ({available} == 1))"
        return stable(expression, keys)

    if kind == "block_device":
        chart_specs = [("busy_ratio", "繁忙率", "percentunit", [None]),
                       ("io_bytes_per_second", "吞吐", "Bps", ["read", "write"]),
                       ("io_operations_per_second", "IOPS", "iops", ["read", "write"])]
    else:
        chart_specs = [("bytes_per_second", "收发流量", "Bps", ["receive", "transmit"]),
                       ("packets_per_second", "收发包速率", "pps", ["receive", "transmit"]),
                       ("packet_loss_ratio", "丢包率", "percentunit", ["receive", "transmit"]),
                       ("utilization_ratio", "链路利用率（收发合计）", "percentunit", [None])]
    for name, label, unit, directions in chart_specs:
        fixed_devices = f'topk by({WORKER_KEYS}) (20, max by({identity_keys}) ({metric(prefix + "available", WORKER_FILTER)} @ end()))'
        detail_note = "网卡链路速率、采集状态和原始累计计数指标仍可独立查询。" if kind == "network_interface" else "磁盘原始累计计数指标仍可独立查询。"
        if name == "utilization_ratio":
            detail_note += "利用率为收发字节速率之和×8/链路速率，截断到1；不是全双工链路单方向饱和度。要求正值链路速率及连续有效计数样本；虚拟网卡或驱动未提供链路速率时显示N/A，不推测容量、不补零，不影响有效收发流量展示。"
        dashboard.panel(f"{code} · {label} / 固定最多20个设备", [
            f'({device(name, direction)} and on({identity_keys}) {fixed_devices})'
            for direction in directions], "timeseries", unit, labels=["{{worker_id}} / {{region}} / {{" + identity + "}}" + (" / " + direction if direction else "") for direction in directions],
            description="跟随顶部Region、Worker筛选，按Worker、Region、设备身份区分曲线，不合并不同Worker的同名设备。每个Worker在时间范围终点固定选取最多20个设备，不使用逐时刻topk限制曲线。" + detail_note)


def tasks():
    dashboard = Dashboard("dataflux-task-operations", "tasks")
    trust(dashboard)
    dashboard.row("02 · 完整任务摘要")
    executions = business("task_executions", TASK + ',state=~"importing|running"', "region,task_type,state")
    dashboard.stats([
        ("T01 · 导入/运行执行", f"sum({executions})", "short"),
        ("T02 · 当前执行已创建分片", f'sum({business("task_active_shards")})', "short"),
        ("T03 · 最长执行耗时 / 非停滞", f'(max({business("task_active_max_execution_elapsed_seconds")}) and (sum({executions}) > 0))', "s"),
        ("T04 · 速度未知执行", f'sum({business("task_active_transfer_speed_unknown")})', "short")])
    dashboard.stats([("E07 · 分片调度等待执行", f'sum({business("task_dispatch_waiting_executions")})', "short"),
                     ("O02 · 到期排队任务", f'sum({business("region_due_tasks")})', "short")])
    detail_warning(dashboard)
    dashboard.row("03 · 四类诊断 / 排队、调度等待、可观测停滞、不可观测")
    dashboard.table("E01 · 到期排队（queue_id）", [("排队秒数", business("task_queue_wait_seconds", TASK, "queue_id,task_id,task_url,region,task_type,source_region,destination_region,owner,owner_display_name,reason"), "s")],
                    "queue_id", ["queue_id", "task_id", "task_url", "region", "task_type", "source_region", "destination_region", "owner", "owner_display_name", "reason"], sort="排队秒数", links=task_links())
    dashboard.table("E07 · 执行中分片调度等待", [("等待秒数", detail("task_dispatch_wait_seconds", TASK, "reason"), "s")], "execution_id", EXECUTION_KEYS.split(",") + ["reason"], sort="等待秒数", links=task_links())
    dashboard.table("E02 · 可观测无进展 / 不可判断时冻结", [
        ("已确认无进展秒数", detail("task_no_progress_observable_seconds", TASK, "phase"), "s"),
        ("当前可观测", stable(detail("task_execution_observable", TASK, "phase,reason"), "execution_id"), "bool")],
        "execution_id", EXECUTION_KEYS.split(",") + ["phase"], sort="已确认无进展秒数", links=task_links(),
        description="当前可观测=0时，秒数是冻结值，不等于持续可判断的停滞。")
    dashboard.table("E08 · 长期不可观测 / 包含终态未收敛", [("已确认不可观测秒数", detail("task_execution_unobservable_seconds", TASK, "reason"), "s")],
                    "execution_id", EXECUTION_KEYS.split(",") + ["reason"], sort="已确认不可观测秒数", links=task_links())
    dashboard.row("04 · 当前执行 / 单对象下钻，不枚举全部task_id")
    columns = [("当前可观测", detail("task_execution_observable", TASK, "phase,reason"), "bool")]
    for label, name, unit in [("执行耗时", "task_execution_elapsed_seconds", "s"), ("进度", "task_progress_ratio", "percentunit"),
                              ("文件处理量", "task_files_transferred", "short"), ("字节处理量", "task_bytes_transferred", "bytes"),
                              ("速度可判断", "task_transfer_speed_observable", "bool")]:
        columns.append((label, stable(detail(name, TASK), "execution_id"), unit))
    for name, label in [("files", "文件"), ("bytes", "字节")]:
        columns += [(label + "总量已知", business("task_total_known", TASK + f',unit="{name}"', "execution_id"), "bool"),
                    (label + "精确总量", stable(detail("task_" + name + "_total", TASK), "execution_id"), "bytes" if name == "bytes" else "short")]
    columns.append(("完整速度", speed("task", TASK, "execution_id"), "Bps"))
    for state in ("pending", "assigned", "dispatched", "running", "unknown", "succeeded", "failed", "canceled", "interrupted"):
        columns.append((state, business("task_shards", TASK + f',state="{state}"', "execution_id"), "short"))
    dashboard.table("T05 · 当前执行详情 / 点击execution_id选中本轮", columns, "execution_id", EXECUTION_KEYS.split(",") + ["phase", "reason"],
                    description="以execution_observable保留未知起点执行，再外连接耗时及进度。九种分片状态分别展示；分母未知时为N/A，处理量不是Counter。", links=task_links(), sort="执行耗时")
    dashboard.text("所选执行", "从上表或异常表点击execution_id；未选择时详情查询严格为空，不扫描全环境分片。只允许单个执行，不提供轮流topk比较。" +
                   f" [清空所选执行](/d/dataflux-task-operations?{LINK_SCOPE}&${{task_type:queryparam}}&var-selected_execution_id={CLEAR_SELECTION_PARAMS})")
    shard_keys = "execution_id,shard_id,attempt_id,worker_id"
    shard_observable = business("shard_transfer_speed_observable", SELECTED_EXECUTION, EXECUTION_KEYS + ",shard_id,attempt_id,worker_id")
    shard_speed = speed("shard", SELECTED_EXECUTION, shard_keys)
    row_join = lambda expression: f'label_join({expression}, "row_key", "|", "execution_id", "shard_id", "attempt_id", "worker_id")'
    dashboard.table("T06 · 所选执行活动分片 / 四字段复合身份", [("速度可判断", row_join(shard_observable), "bool"),
                                                                      ("完整速度", stable(row_join(shard_speed), "row_key"), "Bps")],
                    "row_key", EXECUTION_KEYS.split(",") + ["shard_id", "attempt_id", "worker_id"],
                    description="observable为身份锚点。execution/shard/attempt为系统生成身份，不含分隔符|；worker在最后一段。分片遗漏见kind=shard。", links=task_links())
    dashboard.panel("T07 · 所选执行完整速度", speed("task", SELECTED_EXECUTION, "execution_id"), "timeseries", "Bps", labels=["{{execution_id}}"])
    dashboard.panel("T07 · 所选执行速度可判断", detail("task_transfer_speed_observable"), "timeseries", labels=["{{execution_id}}"])
    dashboard.panel("T07 · 所选执行处理量（不是Counter，不做rate）", [detail("task_bytes_transferred"), detail("task_files_transferred")], "timeseries", "short",
                    labels=["字节处理量", "文件处理量"], overrides=[{"matcher": {"id": "byFrameRefID", "options": "A"}, "properties": [{"id": "unit", "value": "bytes"}]}])
    dashboard.row("05 · 最近24h失败与持久化历史结果")
    for title, name, key, keys, extra in [
        ("任务失败", "task_execution_failure_timestamp_seconds", "execution_id", EXECUTION_KEYS + ",phase", TASK),
        ("Remote同步失败", "remote_sync_failure_timestamp_seconds", "sync_id", "remote_id,sync_id,region", REGION)]:
        expression = stable(metric("dataflux_" + name, extra), keys) + " * 1000"
        dashboard.table("E03 · " + title + " / 固定24h保留", [("失败时间", expression, "dateTimeAsIso")], key, keys.split(","),
                        "仅展示当前快照保留的最近24小时失败执行，不是全部历史失败任务，也不随顶部时间范围扩大保留窗口。近期失败汇总为0且采集有效时，本表无数据属于正常情况；采集失效或明细配额截断也可能导致无数据，不能单凭空表判定没有失败。不可变历史不套business valid过滤；需结合Server页的业务数据有效性。消失可能是过期，不表示故障恢复。", sort="失败时间", links=task_links() if key == "execution_id" else None)
    results(dashboard)
    task_inventory(dashboard)
    return dashboard


def current_tasks(dashboard):
    queued = business("task_queue_wait_seconds", TASK,
                      "task_id,task_name,task_url,region,task_type,source_region,destination_region,owner,owner_display_name,status")
    active = detail("task_execution_observable", TASK, "task_name,status")
    identity = f'((0 * {active} + 1) or on(task_id) (0 * {queued} + 1))'
    columns = [("任务明细", identity, "short"),
               ("分片数", f'sum by(task_id) ({detail("task_shards", TASK, "state")})', "short"),
               ("已传输文件数", detail("task_files_transferred", TASK), "short"),
               ("已传输字节数", detail("task_bytes_transferred", TASK), "bytes"),
               ("进度", detail("task_progress_ratio", TASK), "percentunit"),
               ("传输速度", speed("task", TASK, "task_id"), "Bps")]
    identity_fields = ["task_id", "task_name", "task_type", "owner_display_name", "source_region", "destination_region", "status"]
    panel = dashboard.table("E01/E02/E07/E08/T05 · 当前任务", columns, "task_id",
                            identity_fields + ["task_url"],
                            description="展示已到期排队任务与导入/运行中的当前执行；状态为数据库原始任务状态，不是可观测性或分片状态。任务ID打开DataFlux任务详情。分片数包含当前执行所有逻辑分片；已传输文件数和字节数使用当前执行处理量，不是重试累计流量。任务名和状态需要新版Server身份指标，旧版缺失显示N/A，不猜测名称。排队任务的执行字段未知时不补零。明细受queue/task配额限制，不能以表格行数代替任务库存总数。未到期定时任务、取消/删除中的逐任务明细不在本表枚举。",
                            links={"task_id": task_links()["task_id"]}, sort="任务 ID")
    organize = panel["transformations"][-1]["options"]
    organize["excludeByName"]["Value #A"] = True
    organize["renameByName"].update({"task_id": "任务 ID", "task_name": "任务名", "task_type": "任务类型",
                                    "source_region": "源区域", "destination_region": "目标区域", "status": "状态"})
    ordered_fields = identity_fields + ["Value #" + chr(65 + index) for index in range(1, len(columns))] + ["task_url", "Value #A"]
    organize["indexByName"] = {name: index for index, name in enumerate(ordered_fields)}
    for override in panel["fieldConfig"]["overrides"]:
        override["matcher"]["options"] = {"task_id": "任务 ID"}.get(
            override["matcher"]["options"], override["matcher"]["options"])
    panel["fieldConfig"]["overrides"].extend([
        {"matcher": {"id": "byName", "options": "进度"}, "properties": [
            {"id": "min", "value": 0}, {"id": "max", "value": 1},
            {"id": "decimals", "value": 1}, {"id": "color", "value": {"mode": "fixed", "fixedColor": "blue"}},
            {"id": "custom.cellOptions", "value": {"type": "gauge", "mode": "basic", "valueDisplayMode": "text"}}]},
        {"matcher": {"id": "byName", "options": "任务类型"}, "properties": [
            {"id": "mappings", "value": [{"type": "value", "options": {
                "sync": {"text": "同步"}, "landing": {"text": "归档"},
                "warmup": {"text": "预热"}, "insight": {"text": "洞察"}}}]}]},
        {"matcher": {"id": "byName", "options": "状态"}, "properties": [
        {"id": "custom.cellOptions", "value": {"type": "color-text"}},
        {"id": "mappings", "value": [{"type": "value", "options": {
            "pending": {"text": "等待中", "color": "gray"}, "importing": {"text": "导入中", "color": "blue"},
            "running": {"text": "运行中", "color": "green"}, "canceling": {"text": "取消中", "color": "orange"},
            "deleting": {"text": "删除中", "color": "yellow"}, "completed": {"text": "已完成", "color": "green"},
            "failed": {"text": "失败", "color": "red"}, "canceled": {"text": "已取消", "color": "gray"}}}]}]},
    ])


def execution_summary(dashboard):
    outcomes = TASK + ',result=~"success|failed"'
    result_rate = rollup_rate("task_executions_total", outcomes, "region,task_type,result").replace("$__rate_interval", "$__range")
    failures = rollup_rate("task_executions_total", TASK + ',result="failed"', "region,task_type").replace("$__rate_interval", "$__range")
    duration_sum = rollup_rate("task_execution_duration_seconds_sum", outcomes, "region,task_type").replace("$__rate_interval", "$__range")
    duration_count = rollup_rate("task_execution_duration_seconds_count", outcomes, "region,task_type").replace("$__rate_interval", "$__range")
    valid = f'(count({fresh("business")}) > 0)'
    dashboard.panel("任务失败率", f'((sum({failures}) / sum({result_rate})) and on() (sum({result_rate}) > 0) and on() {valid})',
                    unit="percentunit", width=12,
                    description="所选时间范围内失败执行次数占成功与失败执行总次数的比例，不含取消；不是库存中失败状态任务占比。使用持久化结果Counter，先rate再汇总。范围内无终态样本、样本不足或业务快照无效时显示N/A，不补零；切主时可能受Counter序列切换影响。")
    dashboard.panel("任务平均执行时长", f'((sum({duration_sum}) / sum({duration_count})) and on() (sum({duration_count}) > 0) and on() {valid})',
                    unit="s", width=12,
                    description="所选时间范围内成功或失败且起止时间已知的执行平均耗时，不含取消和未知起点的执行。来自持久化执行耗时Histogram的sum/count，先rate再汇总；不是当前运行任务年龄的平均值。无样本或业务快照无效时显示N/A，切主可能影响窗口估计。")


def task_inventory(dashboard):
    dashboard.row("任务库存")
    inventory = business("tasks", TASK, "region,task_type,status")
    description = "当前数据库保留的任务记录数，包括未到期定时任务和已结束任务；取消/删除中的记录仍计入，物理删除后移除。重跑不增加任务记录数。不是累计执行次数，不受明细配额影响。状态为数据库status，不等同UI派生的waiting/scanning阶段；仅包含当前数据源环境，不按登录用户权限过滤。库存独立每60秒采集，使用task_inventory有效性和150秒新鲜度门槛；失败立即隐藏旧值，不依赖10秒业务快照。"
    dashboard.stats([("任务总数", f"sum({inventory})", "short")])
    summaries = []
    for kind, title in [("sync", "同步任务数"), ("landing", "归档任务数"), ("warmup", "预热任务数"), ("insight", "洞察任务数")]:
        selected = business("tasks", TASK + f',task_type="{kind}"', "region,task_type,status")
        summaries.append((title, f"sum({selected})", "short"))
    dashboard.stats(summaries)
    for panel in dashboard.panels[-5:]:
        panel["description"] = description
    dashboard.panel("任务状态分布", f"sum by(task_type,status) ({inventory})", "timeseries", "short",
                    labels=["{{task_type}} / {{status}}"], description=description + "Gauge不做rate。")
    dashboard.table("任务状态统计", [("任务数", f"sum by(task_type,status) ({inventory})", "short")], "task_type", ["task_type", "status"], description=description)


def server():
    dashboard = Dashboard("dataflux-server-health", "server")
    kubernetes(dashboard)
    trust(dashboard)
    dashboard.row("02 · S01/S03/S06/S07 · 抓取、依赖和快照原始诊断")
    pod = 'pod=~"${pod}"'
    dashboard.panel("S01 · 各Pod抓取状态（主备均需抓取）", metric("up", pod), "timeseries", labels=["{{pod}} / {{instance}}"])
    for title, name, unit in [("S07 · Collector启用", "dataflux_metrics_collector_enabled", "bool"),
                              ("S03 · 最近成功快照原始时间戳", "dataflux_metrics_snapshot_last_success_timestamp_seconds", "short")]:
        dashboard.panel(title, metric(name, pod), labels=["{{pod}} / {{collector}}"], unit=unit)
    dashboard.panel("S07 · 快照失败轮数速率", f'rate({metric("dataflux_metrics_snapshot_errors_total", pod)}[$__rate_interval])', "timeseries", "ops", labels=["{{pod}} / {{collector}}"])
    dashboard.panel("S07 · 采集耗时 P95", f'histogram_quantile(0.95, sum by(le,pod,collector) (rate({metric("dataflux_metrics_collect_duration_seconds_bucket", pod)}[$__rate_interval])))', "timeseries", "s", labels=["{{pod}} / {{collector}}"])
    dependency_time = metric("dataflux_dependency_check_last_completed_timestamp_seconds", pod)
    dependency_up = metric("dataflux_dependency_up", pod)
    dependency = f'({dependency_up} and on({TARGET_KEYS},dependency) ({dependency_time} > 0) and on({TARGET_KEYS},dependency) ((time() - {dependency_time}) >= 0) and on({TARGET_KEYS},dependency) ((time() - {dependency_time}) <= 45) and on({TARGET_KEYS}) ({metric("up", pod)} == 1))'
    dashboard.panel("S06 · 依赖结果 / 展示新鲜度45s，告警门槛另为60s", dependency, labels=["{{pod}} / {{dependency}}"])
    dashboard.panel("S06 · 依赖检查年龄（原始，不过滤45s）", age("dataflux_dependency_check_last_completed_timestamp_seconds", pod), unit="s", labels=["{{pod}} / {{dependency}}"])
    dashboard.panel("S06 · 依赖检查错误速率", f'rate({metric("dataflux_dependency_check_errors_total", pod)}[$__rate_interval])', "timeseries", "ops", labels=["{{pod}} / {{dependency}}"])
    dashboard.panel("E05 · 抓取耗时", metric("scrape_duration_seconds", pod), "timeseries", "s", labels=["{{pod}}"])
    dashboard.panel("E05 · 每轮抓取样本数", metric("scrape_samples_scraped", pod), "timeseries", labels=["{{pod}}"])
    dashboard.row("03 · S08 · 业务归并链路 / 不受business valid过滤")
    for title, name, unit in [("有效性", "business_observation_valid", "bool"), ("归并启用", "observation_projection_enabled", "bool"),
                              ("未处理事件（含隔离）", "observation_events_pending", "short"),
                              ("最老未处理事件年龄", "observation_events_oldest_pending_age_seconds", "s"),
                              ("隔离事件", "observation_events_quarantined", "short")]:
        expression = metric("dataflux_" + name, pod)
        if name.startswith("observation_events"):
            expression += f' and on({TARGET_KEYS}) ({metric("dataflux_observation_projection_last_success_timestamp_seconds", pod)} > 0)'
        dashboard.panel("S08 · " + title, expression, unit=unit, labels=["{{pod}}"])
    dashboard.panel("S08 · 归并最近成功年龄（空批次也刷新）", age("dataflux_observation_projection_last_success_timestamp_seconds", pod), unit="s", labels=["{{pod}}"])
    dashboard.panel("S08 · 归并错误速率", f'rate({metric("dataflux_observation_projection_errors_total", pod)}[$__rate_interval])', "timeseries", "ops", labels=["{{pod}}"])
    dashboard.row("04 · E09/S04/S07 · 诊断清理与明细容量")
    dashboard.panel("E09 · 清理启用（独立于business开关）", metric("dataflux_observation_cleanup_enabled", pod), labels=["{{pod}}"])
    dashboard.panel("E09 · 清理最近成功年龄 / 每小时执行", age("dataflux_observation_cleanup_last_success_timestamp_seconds", pod), unit="s", labels=["{{pod}}"])
    cleanup_time = metric("dataflux_observation_cleanup_last_success_timestamp_seconds", pod)
    overdue = f'({metric("dataflux_observation_cleanup_oldest_overdue_seconds", pod)} and on({TARGET_KEYS}) ({metric("dataflux_observation_cleanup_enabled", pod)} == 1) and on({TARGET_KEYS}) ({cleanup_time} > 0) and on({TARGET_KEYS}) ((time() - {cleanup_time}) >= 0) and on({TARGET_KEYS}) ((time() - {cleanup_time}) <= 7200) and on({TARGET_KEYS}) ({metric("up", pod)} == 1))'
    dashboard.panel("E09 · 最老超期记录 / 清理观测2h内有效", overdue, unit="s", labels=["{{pod}}"])
    dashboard.panel("E09 · 清理错误速率", f'rate({metric("dataflux_observation_cleanup_errors_total", pod)}[$__rate_interval])', "timeseries", "ops", labels=["{{pod}}"])
    dashboard.panel("S04 · 已发布明细系列（最后成功快照）", metric("dataflux_business_metrics_detail_series", pod), labels=["{{pod}} / {{kind}}"])
    detail_warning(dashboard)
    dashboard.panel("S07 · 累计明细省略速率 / Worker不截断", f'rate({metric("dataflux_metrics_series_dropped_total", pod)}[$__rate_interval])', "timeseries", "ops", labels=["{{pod}} / {{collector}} / {{reason}}"])
    dashboard.row("05 · S05 · 各Server进程 / 不受业务采集开关影响")
    resident = metric("process_resident_memory_bytes", pod)
    total_memory = f'sum(max by(pod,instance) ({resident} and on({TARGET_KEYS}) ({metric("up", pod)} == 1)))'
    dashboard.panel("S05 · Server 内存用量", [metric("go_memstats_heap_alloc_bytes", pod), resident, total_memory],
                    "timeseries", "bytes", labels=["堆内存 {{pod}}", "常驻内存 {{pod}}", "总内存用量"],
                    description="同图展示各Server进程Go堆内存、常驻内存RSS及主备RSS总和。总内存用量仅汇总当前抓取成功的进程，不将堆内存与RSS重复相加，也不表示容器limit；抓取失败节点不计入，需结合采集目标状态判断是否完整。曲线不堆叠。")
    dashboard.panel("S05 · Goroutines", metric("go_goroutines", pod), "timeseries", labels=["{{pod}}"])
    dashboard.panel("S05 · CPU核数 / rate(process_cpu_seconds_total)", f'rate({metric("process_cpu_seconds_total", pod)}[$__rate_interval])', "timeseries", labels=["{{pod}}"])
    dashboard.panel("S05 · 任务查询耗时 P95（滚动5m）", f'histogram_quantile(0.95, sum by(le,pod,exported_endpoint) (rate({metric("dataflux_task_query_duration_seconds_bucket", pod)}[5m])))', "timeseries", "s", labels=["{{pod}} / {{exported_endpoint}}"],
                    description="按 Server Pod 和 API 路径展示最近5分钟任务查询耗时 P95。无请求窗口不计算分位数并保留为空档；结合请求次数面板区分无流量与采集异常。平台抓取将原 endpoint 标签保存为 exported_endpoint。")
    http_panels(dashboard, pod)
    dashboard.panel("任务查询次数（滚动5m）", f'sum by(pod,exported_endpoint) (increase({metric("dataflux_task_query_duration_seconds_count", pod)}[5m]))', "timeseries", "short", labels=["{{pod}} / {{exported_endpoint}}"],
                    description="各 Server Pod 和 API 路径最近5分钟的请求次数；用于区分无请求窗口与指标采集异常。")
    database_panels(dashboard, pod)
    grpc_panels(dashboard, pod)
    return dashboard


def database_panels(dashboard, pod):
    start = len(dashboard.panels)
    dashboard.row("数据库访问")
    operations = pod + ',operation!~"acquire|connect|prepare"'
    for database, name in (("postgres", "PostgreSQL"), ("redis", "Redis")):
        operation_scope = operations + f',database="{database}"'
        error_scope = pod + f',database="{database}"'
        dashboard.panel(f"{name} 操作速率", f'sum by(pod,pool,operation) (rate({metric("dataflux_database_operations_total", operation_scope)}[$__rate_interval]))', "timeseries", "ops", labels=["{{pod}} / {{pool}} / {{operation}}"],
                        description=f"{name}驱动层操作/批次完成速率，不等于用户请求QPS或数据库事务TPS。批量操作按批计数，单独排除连接获取、建连和prepare。")
        dashboard.panel(f"{name} 错误速率", f'sum by(pod,pool,operation,error_type) (rate({metric("dataflux_database_errors_total", error_scope)}[$__rate_interval]))', "timeseries", "ops", labels=["{{pod}} / {{pool}} / {{operation}} / {{error_type}}"],
                        description=f"{name}驱动层错误速率，按固定错误类别区分超时、取消、死锁、序列化失败、约束冲突等；Redis未命中不算错误。包含acquire/connect/prepare，嵌套调用可能分别记录同一故障，不可解读为唯一故障数。缺失样本保留N/A，不补零。")
    for database, name, description in [
        ("postgres", "PostgreSQL", "Query计到Rows关闭，含消费结果的时间，不是纯SQL执行时间。"),
        ("redis", "Redis", "包含连接池等待、驱动重试及网络往返，不是Redis服务端纯执行时间。"),
    ]:
        duration_scope = operations + f',database="{database}"'
        for percentile in (95, 99):
            dashboard.panel(f"{name} 操作耗时 P{percentile}", f'histogram_quantile({percentile / 100}, sum by(le,pod,pool,operation) (rate({metric("dataflux_database_operation_duration_seconds_bucket", duration_scope)}[$__rate_interval])))', "timeseries", "s", labels=["{{pod}} / {{pool}} / {{operation}}"],
                            description=f"{name}驱动操作耗时，含成功和失败。" + description + "排除acquire/connect/prepare；批次整批计时，不把整批耗时复制给每条命令。无操作或缺失样本时为N/A。")
    acquire_scope = pod + ',database="postgres",operation="acquire"'
    dashboard.panel("PostgreSQL 获取连接耗时", f'histogram_quantile(0.95, sum by(le,pod,pool) (rate({metric("dataflux_database_operation_duration_seconds_bucket", acquire_scope)}[$__rate_interval])))', "timeseries", "s", labels=["{{pod}} / {{pool}}"],
                    description="连接池Acquire耗时P95，包括等待、可能的建连及健康检查。business和projection连接池分别展示，不与SQL耗时相加推导接口耗时。")
    for database, prefix in (("postgres", "PostgreSQL"), ("redis", "Redis")):
        pool_scope = pod + f',database="{database}"'
        postgres = database == "postgres"
        for title, name, unit, counter, description, legend in [
            ("连接数", "connections", "short", False,
             "各连接池total、idle、acquired、constructing连接数；total包含子状态，不应把各状态相加。" if postgres else "各连接池total、idle连接数；total包含idle，不应相加。不包含PubSub专用连接。",
             "{{pod}} / {{pool}} / {{state}}"),
            ("连接池配置", "limit", "short", False,
             "各PostgreSQL连接池最大连接数。" if postgres else "各Redis连接池优先展示MaxActiveConns，未设硬限制时为PoolSize参考值，不保证是硬上限。",
             "{{pod}} / {{pool}}"),
            ("连接池等待速率", "waits_total", "ops", True,
             "成功Acquire中发生等待的次数每秒速率，不包含失败的连接获取，不是当前等待队列长度。" if postgres else "等待连接的次数每秒速率，不是当前等待队列长度或平均等待时间。",
             "{{pod}} / {{pool}}"),
            ("连接获取取消速率" if postgres else "连接池超时速率", "timeouts_total", "ops", True,
             "因上下文取消而失败的Acquire次数每秒速率，包含deadline超时，不是SQL取消次数。" if postgres else "连接池等待超时次数每秒速率，不是Redis命令超时次数。",
             "{{pod}} / {{pool}}"),
        ]:
            source = metric("dataflux_database_pool_" + name, pool_scope)
            expression = f'rate({source}[$__rate_interval])' if counter else source
            dashboard.panel(f"{prefix} {title}", expression, "timeseries", unit, labels=[legend],
                            description=description + "只读取本地连接池统计，不触发额外数据库查询；缺失样本保留N/A，不补零。")
    dashboard.panel("Redis 等待请求数", metric("dataflux_database_pool_pending_requests", pod + ',database="redis"'), "timeseries", "short", labels=["{{pod}} / {{pool}}"],
                    description="当前等待Redis连接的请求数，不是连接数或PubSub订阅数。只读取本地连接池统计，不触发额外数据库查询；缺失样本保留N/A，不补零。")
    redis_scope = pod + ',database="redis"'
    wait_duration_source = metric("dataflux_database_pool_wait_duration_seconds_total", redis_scope)
    wait_count_source = metric("dataflux_database_pool_waits_total", redis_scope)
    wait_duration = f'rate({wait_duration_source}[$__rate_interval])'
    wait_count = f'rate({wait_count_source}[$__rate_interval])'
    average_wait = f'(({wait_duration} / {wait_count}) and ({wait_count} > 0))'
    no_wait = f'((0 * {wait_duration}) and ({wait_duration} == 0) and ({wait_count} == 0))'
    wait_expression = f'(1000 * ({average_wait} or {no_wait}))'
    for source in (wait_duration_source, wait_count_source):
        wait_expression = f'({wait_expression} and ((time() - timestamp({source})) >= 0) and ((time() - timestamp({source})) <= 45))'
    wait_expression = f'({wait_expression} and on({TARGET_KEYS}) ({metric("up", pod)} == 1))'
    dashboard.panel("Redis 平均连接等待", wait_expression, "timeseries", "ms", labels=["{{pod}} / {{pool}}"],
                    description="Server等待Redis连接池空闲连接的平均排队时间，只统计发生等待的连接获取，不是Redis命令耗时、网络延迟或建连耗时。累计等待时间增量除以等待次数增量，以毫秒展示；抓取成功、两项计数器样本均在45秒内且速率有效时，无等待显示0 ms。未配置Redis、指标缺失、样本不足或抓取失败仍为N/A。用于识别连接池争用，结合等待请求数、池连接数和操作耗时判断是并发压力、连接占用过久还是池容量不足，不能仅凭此值判断Redis服务端慢。")
    for panel in dashboard.panels[start:]:
        if panel["type"] == "timeseries":
            panel["options"]["legend"].update({"placement": "right", "width": 360})


def grpc_panels(dashboard, pod):
    dashboard.row("gRPC 通信")
    grouping = "pod,exported_service,method,rpc_type"
    legend = "{{pod}} / {{method}} / {{rpc_type}}"
    dashboard.panel("gRPC 调用速率", f'sum by({grouping}) (rate({metric("dataflux_grpc_started_total", pod)}[$__rate_interval]))', "timeseries", "reqps", labels=[legend],
                    description="注册RPC的启动速率。Connect、ResultStream等长连接只在建立时计一次，不代表流内消息吞吐。")
    dashboard.panel("gRPC 活动调用", metric("dataflux_grpc_active", pod), "timeseries", "short", labels=[legend],
                    description="已开始但尚未结束的RPC/流数量。一个Agent可能同时有多条流，不等于在线Worker数。")
    dashboard.panel("gRPC 底层连接数", metric("dataflux_grpc_connections", pod), "timeseries", "short", labels=["{{pod}}"],
                    description="底层gRPC HTTP/2 transport连接数，不是Worker数或RPC/流数；一个连接可承载多个Worker的多条长流，因此连接数小于活动Worker数是正常的。")
    dashboard.panel("gRPC 建连速率", f'rate({metric("dataflux_grpc_connections_total", pod)}[$__rate_interval])', "timeseries", "ops", labels=["{{pod}}"],
                    description="底层连接建立速率，可辅助识别频繁重连。")
    dashboard.panel("gRPC 消息速率", f'sum by({grouping},direction) (rate({metric("dataflux_grpc_messages_total", pod)}[$__rate_interval]))', "timeseries", "ops", labels=[legend + " / {{direction}}"],
                    description="Server收发消息速率，流未结束也持续累积，适合观察Agent心跳、事件和结果流实际吞吐。")
    message_throughput = f'sum by({grouping},direction) (rate({metric("dataflux_grpc_message_bytes_total", pod)}[$__rate_interval]))'
    wire_throughput = f'sum by({grouping},direction) (rate({metric("dataflux_grpc_wire_bytes_total", pod)}[$__rate_interval]))'
    dashboard.panel("gRPC 消息与帧吞吐", [message_throughput, wire_throughput], "timeseries", "Bps",
                    labels=["消息 {{pod}} / {{method}} / {{rpc_type}} / {{direction}}", "帧 {{pod}} / {{method}} / {{rpc_type}} / {{direction}}"],
                    description="同图对比两种字节速率：消息为未压缩Protobuf大小；帧为压缩后消息及gRPC framing，不含HTTP/2、TLS和TCP开销，不能等同网卡流量。长流未结束也持续更新。")


def http_panels(dashboard, pod):
    start = len(dashboard.panels)
    dashboard.row("HTTP 接口")
    api_scope = pod + ',request_kind="api"'
    request_rate = f'rate({metric("dataflux_http_requests_total", api_scope)}[$__rate_interval])'
    total_rate = f'sum by(pod) ({request_rate})'
    observed_rate = f'sum by(pod) (rate({metric("dataflux_http_requests_total", pod)}[$__rate_interval]))'
    healthy_pods = f'max by(pod) ({metric("up", pod)}) == 1'
    dashboard.panel("HTTP QPS", f'sum by(pod) (rate({metric("dataflux_http_requests_total", pod)}[$__rate_interval]))', "timeseries", "reqps", labels=["{{pod}}"],
                    description="Server 业务端口每秒结束的 HTTP 请求数，包含认证拒绝、主备拒绝、探针、静态资源和已结束的长连接；不包含9091指标抓取。不是任务完成 TPS。")
    dashboard.panel("接口 QPS", f'sum by(method,route) ({request_rate})', "timeseries", "reqps", labels=["{{method}} {{route}}"],
                    description="按方法和路由模板聚合所有 Server 的普通 API 完成速率，包含401/403/503；不含SSE、上传下载、探针和静态资源。")
    dashboard.panel("HTTP 响应状态", f'sum by(status_code) (rate({metric("dataflux_http_requests_total", pod)}[$__rate_interval]))', "timeseries", "reqps", labels=["{{status_code}}"],
                    description="所有 HTTP 请求的状态分布。aborted表示处理函数panic或主动中断，不伪造500响应；hijacked表示没有已记录状态码的连接接管。")
    for title, codes, description in [
        ("接口服务端失败率", '5..|aborted', "5xx响应及异常中断占普通API请求的比例；401/403不算服务端错误。"),
        ("接口客户端错误率", '4..', "4xx响应占普通API请求的比例，包含认证拒绝和参数错误。"),
    ]:
        failure_scope = api_scope + f',status_code=~"{codes}"'
        failures = f'sum by(pod) (rate({metric("dataflux_http_requests_total", failure_scope)}[$__rate_interval]))'
        ratio = f'((({failures} or on(pod) (0 * {total_rate})) / {total_rate}) and on(pod) ({total_rate} > 0))'
        ratio = f'(({ratio} or on(pod) (0 * {observed_rate})) and on(pod) ({healthy_pods}))'
        dashboard.panel(title, ratio, "timeseries", "percentunit", labels=["{{pod}}"],
                        description=description + "抓取正常且HTTP计数器有有效速率样本时，无普通API请求或无对应错误显示0%；抓取失败、缺少HTTP指标或样本不足仍为N/A，不以补零掩盖采集异常。")
    for percentile in (50, 95, 99):
        histogram = f'sum by(le,method,route) (rate({metric("dataflux_http_request_duration_seconds_bucket", api_scope)}[$__rate_interval]))'
        dashboard.panel(f"接口耗时 P{percentile}", f'histogram_quantile({percentile / 100}, {histogram})', "timeseries", "s", labels=["{{method}} {{route}}"],
                        description=f"普通API在滚动窗口内的P{percentile}处理耗时，包括认证、主备判断和响应序列化/写入；不含SSE和文件传输，无请求时为N/A。跨Pod先合并桶再计算分位数。")
    duration_sum = f'sum by(method,route) (rate({metric("dataflux_http_request_duration_seconds_sum", api_scope)}[$__rate_interval]))'
    duration_count = f'sum by(method,route) (rate({metric("dataflux_http_request_duration_seconds_count", api_scope)}[$__rate_interval]))'
    dashboard.panel("接口平均耗时", f'(({duration_sum} / {duration_count}) and ({duration_count} > 0))', "timeseries", "s", labels=["{{method}} {{route}}"],
                    description="普通API累计处理时间增量除以请求次数增量，不平均各Pod平均值。无请求时为N/A。")
    for title, kind, description in [
        ("接口并发请求", "api", "正在执行的普通API请求数，包含正在认证的请求。"),
        ("SSE 连接数", "stream", "尚未结束的事件流请求数；连接存续期间不进入已完成请求计数和耗时直方图。"),
        ("文件传输请求数", "transfer", "当前上传清单或导出CSV的HTTP请求数，不是Worker后台复制任务数。"),
    ]:
        kind_scope = pod + f',request_kind="{kind}"'
        dashboard.panel(title, f'sum by(pod) ({metric("dataflux_http_requests_in_flight", kind_scope)})', "timeseries", "short", labels=["{{pod}}"],
                        description=description + "Gauge直接展示，不做rate；该类请求从未出现时无序列。")
    for panel in dashboard.panels[start:]:
        for target in panel.get("targets", []):
            if "$__rate_interval" in target["expr"]:
                target["expr"] = target["expr"].replace("$__rate_interval", "5m")
                panel["description"] += "使用滚动5分钟窗口，降低30秒采样及低流量带来的短窗口断点；首次请求前、重启或缺失采样不补零，不连接空白。"
        if panel["title"] in ("接口 QPS", "HTTP 响应状态"):
            panel["options"]["legend"].update({"placement": "right", "width": 360})
        if panel["type"] == "timeseries":
            panel["fieldConfig"]["defaults"]["custom"].update({"showPoints": "auto", "pointSize": 4})


def kubernetes(dashboard):
    dashboard.row("06 · Kubernetes独立诊断 / 使用cluster适配，不伪造environment")
    dashboard.text("平台指标适配边界", "KSM指标按cluster+namespace+service隔离。Server可用副本取Deployment状态，不等于Service就绪端点数；缺失或过期数据保持N/A。Agent同时提供StatefulSet和DaemonSet诊断，不把不存在的DaemonSet显示为0。")

    def ksm(name, extra="", namespace=True):
        selector = 'cluster="${cluster}",service="${ksm_service}"'
        if namespace:
            selector += ',namespace="${namespace}"'
        return f'{name}{{{selector}{"," + extra if extra else ""}}}'

    def live_ksm(name, extra=""):
        source = ksm(name, extra)
        return f'({source} and ((time() - timestamp({source})) >= 0) and ((time() - timestamp({source})) <= 45))'

    deployment = 'deployment="${server_deployment}"'
    desired = f'max by(cluster,namespace) ({live_ksm("kube_deployment_spec_replicas", deployment)})'
    pod_owner_source = live_ksm("kube_pod_owner", 'owner_kind="ReplicaSet"')
    replica_owner_source = live_ksm("kube_replicaset_owner", 'owner_kind="Deployment",owner_name="${server_deployment}"')
    pod_owner = f'max by(cluster,namespace,pod,owner_name) ({pod_owner_source})'
    replica_owner = f'label_replace(max by(cluster,namespace,replicaset) ({replica_owner_source}), "owner_name", "$1", "replicaset", "(.*)")'
    server_pods = f'max by(cluster,namespace,pod) ({pod_owner} * on(cluster,namespace,owner_name) group_left {replica_owner})'
    running_source = live_ksm("kube_pod_container_status_running", 'container="${server_container}"')
    running = f'sum by(cluster,namespace) (max by(cluster,namespace,pod) ({running_source}) * on(cluster,namespace,pod) {server_pods})'
    dashboard.panel("S02 · Server Running / Deployment期望副本", [running, desired], labels=["Running", "期望副本"])
    available = f'max by(cluster,namespace,deployment) ({live_ksm("kube_deployment_status_replicas_available", deployment)})'
    dashboard.panel("O08 · Server 可用副本数", available,
                    description="Server Deployment的可用副本数：Pod持续Ready达到minReadySeconds后计入。展示整个Deployment，不受副本筛选影响；不等于Running数量或Service就绪端点数。按Deployment去重KSM重复采样，仅使用0–45秒内的样本；有效零值显示0，缺失或过期显示N/A。")
    for kind in ("statefulset", "daemonset"):
        if kind == "statefulset":
            extra = 'statefulset=~"${agent_statefulset}"'
            ready_name = "kube_statefulset_status_replicas_ready"
            desired_name = "kube_statefulset_replicas"
        else:
            extra = 'daemonset="${agent_daemonset}"'
            ready_name = "kube_daemonset_status_number_available"
            desired_name = "kube_daemonset_status_desired_number_scheduled"
        ready = f'max by(cluster,namespace,{kind}) ({live_ksm(ready_name, extra)})'
        desired = f'max by(cluster,namespace,{kind}) ({live_ksm(desired_name, extra)})'
        dashboard.panel("E06 · Agent " + kind + " Ready / Desired", [ready, desired], labels=["Ready {{" + kind + "}}", "Desired {{" + kind + "}}"])
        dashboard.panel("E06 · Agent " + kind + " 可用率 / desired=0为N/A", f"(({ready} / {desired}) and ({desired} > 0))", unit="percentunit", labels=["{{" + kind + "}}"])
    dashboard.row("网络流量")
    for direction, title in [("receive", "Server 接收流量"), ("transmit", "Server 发送流量")]:
        source = f'container_network_{direction}_bytes_total{{cluster="${{cluster}}",namespace="${{namespace}}",job="kubelet",metrics_path="/metrics/cadvisor",pod=~"${{pod}}",interface!="lo"}}'
        rates = f'max by(cluster,namespace,pod,interface) (rate({source}[$__rate_interval]))'
        fresh_source = f'max by(cluster,namespace,pod,interface) ((time() - timestamp({source}) >= 0) and (time() - timestamp({source}) <= 45))'
        expression = f'({rates} and on(cluster,namespace,pod,interface) {fresh_source}) and on(cluster,namespace,pod) ({server_pods} == 1)'
        dashboard.panel(title, expression, "timeseries", "Bps", labels=["{{pod}} / {{interface}}"],
                        description="来自kubelet/cAdvisor的Server Pod网络命名空间吞吐，包含HTTP、gRPC、数据库等全部流量。按Deployment owner链筛选，逐Pod/网卡去重，不跨网卡相加以避免隧道重复计数。不按Server容器名过滤，Pod网络通常由pause容器导出。依赖新鲜KSM与cAdvisor样本，缺失为N/A。")


def generate():
    dashboards, coverage = separated()
    directory = ROOT / "embedded"
    directory.mkdir(exist_ok=True)
    for dashboard in dashboards:
        embedded = embedded_dashboard(dashboard.model)
        (directory / (embedded["uid"] + ".json")).write_text(json.dumps(embedded, ensure_ascii=False, indent=2) + "\n")
    dashboards.insert(0, home())
    coverage["dataflux-home"] = {"title": TITLES["dataflux-home"], "sections": {
        "监控导航": {"panels": 1, "queries": 0, "design_ids": []}}}
    for dashboard in dashboards:
        dashboard.write()
    (ROOT / "inventory.json").write_text(json.dumps(coverage, ensure_ascii=False, indent=2) + "\n")


def embedded_dashboard(original):
    dashboard = copy.deepcopy(original)
    dashboard["uid"] += "-embed"
    dashboard["title"] += " · Embedded"
    dashboard["description"] += " DataFlux内嵌版：数据源由Server环境配置提供，隐藏选择器不构成访问控制。"
    dashboard["links"] = []
    for item in dashboard["templating"]["list"]:
        if item["name"] == "datasource":
            item["hide"] = 2

    def rewrite(value):
        if isinstance(value, dict):
            return {key: rewrite(child) for key, child in value.items()}
        if isinstance(value, list):
            return [rewrite(child) for child in value]
        if isinstance(value, str):
            match = re.match(r"^/d/(dataflux-overview|dataflux-server-health|dataflux-worker-resources)\?", value)
            if match:
                return value.replace(match.group(0), f"/d/{match.group(1)}-embed?", 1) + "&kiosk=1&hideLogo=1&theme=light&refresh="
        return value

    return rewrite(dashboard)


def home():
    dashboard = Dashboard("dataflux-home", "overview")
    datasource = combined_variables()[0]
    destination = 'var-datasource=${datasource:percentencode}&from=${__from}&to=${__to}'
    dashboard.model.update({
        "description": "DataFlux监控导航：业务、Server与Worker资源。",
        "templating": {"list": [datasource]},
        "links": [{"title": "监控首页", "type": "link", "url": "/d/dataflux-home",
                   "keepTime": True, "includeVars": False}],
    })
    cards = []
    for uid, heading, color, button_color, description in (
        ("dataflux-overview", "业务监控", "#fa8c16", "#ad4e00", "任务总览、传输字节量、任务状态与传输趋势"),
        ("dataflux-server-health", "Server 监控", "#1890ff", "#0050b3", "副本与运行状态、HTTP、数据库、gRPC与网络流量"),
        ("dataflux-worker-resources", "Worker 监控", "#52c41a", "#237804", "在线与调度状态、CPU、内存、文件系统、磁盘与网卡"),
    ):
        url = escape(f"/d/{uid}?{destination}", quote=True)
        cards.append(f'''<div style="flex: 1 1 260px; min-width: 0; display: flex; flex-direction: column; gap: 15px;">
  <div style="color: #1890ff; font-size: 15px; text-align: center;">{heading}</div>
  <div style="height: 4px; background-color: {color}; border-radius: 2px;"></div>
  <a href="{url}" style="display: block; background-color: {button_color}; color: white; padding: 20px 12px; border-radius: 4px; text-decoration: none; font-size: 15px; font-weight: 600; text-align: center; box-shadow: 0 1px 3px rgba(0,0,0,0.1);">{TITLES[uid]}</a>
  <div style="font-size: 13px; line-height: 1.8; text-align: center; opacity: 0.8;">{description}</div>
</div>''')
    dashboard.text("", '<div style="width: 100%; padding: 10px 20px;">'
                   '<div style="font-size: 18px; font-weight: 600; margin-bottom: 28px; text-align: center;">DataFlux 监控导航</div>'
                   '<div style="display: flex; flex-wrap: wrap; gap: 28px; padding: 0 10px;">'
                   + "\n".join(cards) + '</div></div>')
    panel = dashboard.panels[0]
    panel.update({"description": "点击入口进入对应仪表盘，沿用所选数据源和时间范围；不执行指标查询。",
                  "gridPos": {"x": 0, "y": 0, "w": 24, "h": 12}})
    panel["options"]["mode"] = "html"
    panel.pop("fieldConfig")
    return dashboard


def combined_variables(select_worker=False, select_pod=False, select_task_trend=False):
    values = [variable("datasource", kind="datasource")]
    values[0].update({"label": "数据源", "query": "prometheus", "refresh": 1,
                      "regex": "", "options": [],
                      "multi": False, "includeAll": False, "allowCustomValue": False,
                      "current": {}})
    cluster = variable("cluster", 'label_values(up{job="dataflux-metrics",namespace="dataflux"}, cluster)', hidden=True)
    cluster.update({"refresh": 2, "skipUrlSync": True, "current": {}, "allowCustomValue": False})
    values.append(cluster)
    defaults = {"namespace": "dataflux", "job": "dataflux-metrics", "region": ".*",
                "task_type": ".*", "worker_id": ".*", "pod": ".*", "ksm_service": "kube-state-metrics",
                "server_deployment": "dataflux-server", "server_container": "dataflux-server",
                "agent_statefulset": "dataflux-worker-.*", "agent_daemonset": "dataflux-agent",
                "selected_execution_id": "", "selected_cluster": ""}
    values.extend(variable(name, kind="textbox", hidden=True, default=value) for name, value in defaults.items())
    if select_task_trend:
        task_types = [("同步", "sync"), ("归档", "landing"), ("预热", "warmup"), ("洞察", "insight")]
        task_type = variable("trend_task_type", kind="custom")
        task_type.update({"label": "任务类型", "query": ",".join(f"{label} : {value}" for label, value in task_types),
                          "multi": True, "includeAll": True, "allValue": ".*", "allowCustomValue": False,
                          "current": {"text": "All", "value": "$__all"},
                          "options": [{"text": "All", "value": "$__all", "selected": True}] +
                                     [{"text": label, "value": value, "selected": False} for label, value in task_types],
                          "description": "仅筛选任务传输趋势，不影响业务总览。"})
        creator_candidates = metric("dataflux_task_execution_observable", REGION + ',task_type=~"${trend_task_type:regex}",owner!=""')
        creator_names = f'label_replace(count_over_time({creator_candidates}[$__range]), "owner_display_name", "未知创建者", "owner_display_name", "^$")'
        creator = variable("trend_task_owner", f'query_result(max by(owner,owner_display_name) ({creator_names}))', multi=True,
                           regex='/owner="(?<value>[^"]+)".*owner_display_name="(?<text>[^"]+)"/')
        creator.update({"label": "任务创建者", "refresh": 2, "allowCustomValue": False,
                        "description": "按所选时间范围和任务类型加载创建者，显示姓名、按owner身份筛选，支持多选和全部；不合并同名用户，仅影响任务传输趋势及任务ID候选。"})
        task_candidates = metric("dataflux_task_execution_observable", REGION + ',task_type=~"${trend_task_type:regex}",owner=~"${trend_task_owner:regex}",task_id!=""')
        task_id = variable("trend_task_id", f'query_result(max by(task_id) (count_over_time({task_candidates}[$__range])))',
                           multi=True, regex='/task_id="([^"]+)"/')
        task_id.update({"label": "任务ID", "refresh": 2, "allowCustomValue": False,
                        "description": "从所选时间范围内已采集的执行身份指标加载任务ID，随时间和任务类型刷新，支持搜索、多选及全部。候选不保证有有效传输速度；仅筛选传输趋势。"})
        values.extend([task_type, creator, task_id])
    if select_pod:
        pod = variable("pod", f'label_values({metric("up")}, pod)', multi=True)
        pod.update({"label": "副本", "refresh": 2, "allowCustomValue": False})
        values = [pod if item["name"] == "pod" else item for item in values]
    if not select_worker:
        values.append(variable("selected_worker_id", kind="textbox", hidden=True))
        return values
    region = variable("region", f'label_values({metric("dataflux_worker_connected")}, region)', multi=True)
    worker_id = variable("worker_id", f'label_values({metric("dataflux_worker_connected", REGION)}, worker_id)', multi=True)
    for item, label in ((region, "Region"), (worker_id, "Worker")):
        item.update({"label": label, "refresh": 2, "allowCustomValue": False})
    values = [region if item["name"] == "region" else worker_id if item["name"] == "worker_id" else item
              for item in values]
    public_url = variable("worker_public_url", f'label_values({metric("dataflux_worker_connected")}, worker_url)',
                          hidden=True, regex=r'/^(https?:\/\/.+)\/#\/workers\/[^\/]+$/')
    public_url.update({"refresh": 2, "current": {}, "skipUrlSync": True, "allowCustomValue": False})
    values.append(public_url)
    return values


def concise_title(title):
    title = re.sub(r"\b[OWTSE]\d{2}\b", "", title)
    title = re.sub(r"^\d+\s*·\s*", "", title).strip(" ·/")
    title = re.split(r"\s+[/·→]\s+|[（(]", title)[0].strip()
    return title


def presentation_panels(original):
    panel = copy.deepcopy(original)
    source_title = panel["title"]
    title = concise_title(source_title)
    aliases = {
        "采集目标 up": "抓取状态", "Collector 启用": "采集器状态", "业务观测 valid": "业务数据有效性",
        "各Pod抓取状态": "抓取状态趋势", "Collector启用": "采集器状态",
        "Worker": "快照年龄", "导入/运行执行": "活动执行数", "执行中调度等待": "调度等待执行数",
        "分片调度等待执行": "调度等待执行数", "在线 Worker": "在线 Worker 数",
        "到期排队任务": "排队任务数", "任务失败": "任务失败数", "Remote失败": "Remote 失败数",
        "已知速度小计": "已知传输速度", "速度未知 Worker": "速度未知 Worker 数",
        "区域调度事实": "区域容量", "取消/删除仍未退出": "取消中执行数", "明细遗漏": "遗漏明细数",
        "各区域已知速度小计": "区域传输速度", "各区域速度未知 Worker": "区域未知速度 Worker 数",
        "成功执行耗时 P95": "成功执行耗时 P95", "任务终态结果速率": "任务结果速率",
        "Remote终态结果速率": "Remote 结果速率", "速度可判断": "速度已知 Worker 数",
        "速度未知": "速度未知 Worker 数", "调度": "Worker 调度状态", "样本": "Worker 样本状态",
        "可用性": "Worker 资源可用性", "时间覆盖": "Worker 样本覆盖", "压力": "Worker 资源压力",
        "Worker列表": "Worker 列表", "所选Worker完整业务传输速度": "Worker 传输速度",
        "所选Worker CPU": "CPU 使用率", "所选Worker 内存": "内存使用率",
        "所选Worker 文件系统": "文件系统使用率", "Host内存占用": "宿主机内存使用率",
        "Host load1": "宿主机负载", "资源域质量": "资源域状态", "资源样本序列缺口": "样本序列缺口",
        "当前执行已创建分片": "执行分片数", "最长执行耗时": "最长执行耗时", "速度未知执行": "速度未知执行数",
        "到期排队": "排队任务", "执行中分片调度等待": "调度等待执行", "可观测无进展": "执行无进展",
        "长期不可观测": "不可观测执行", "当前执行详情": "执行列表", "所选执行活动分片": "分片列表",
        "所选执行完整速度": "执行传输速度", "所选执行速度可判断": "执行速度可观测性",
        "Remote同步失败": "Remote 失败记录", "最近成功快照原始时间戳": "快照成功时间",
        "快照失败轮数速率": "快照失败速率", "依赖结果": "依赖状态", "依赖检查年龄": "依赖检查年龄",
        "有效性": "业务数据有效性", "归并启用": "归并器状态", "未处理事件": "积压事件数",
        "隔离事件": "隔离事件数", "归并最近成功年龄": "归并成功年龄", "清理启用": "清理器状态",
        "清理最近成功年龄": "清理成功年龄", "最老超期记录": "最老超期记录年龄",
        "已发布明细系列": "已发布明细数", "累计明细省略速率": "明细省略速率",
        "CPU核数": "Server CPU 使用核数",
    }
    panel["title"] = aliases.get(title, title)
    if panel["title"] == "离线 Worker":
        panel["fieldConfig"]["defaults"]["color"] = {"mode": "fixed", "fixedColor": "gray"}
    if title in ("任务查询耗时 P95", "任务查询次数"):
        panel["title"] = title + "（滚动5m）"
    description = re.sub(r"\b[OWTSE]\d{2}\b", "", source_title).strip(" ·")
    panel["description"] = description + "。" + panel.get("description", "")
    if panel["type"] == "stat" and panel["title"] in ("任务失败数", "Remote 失败数"):
        defaults = panel["fieldConfig"]["defaults"]
        defaults["color"] = {"mode": "thresholds"}
        defaults["thresholds"] = {"mode": "absolute", "steps": [
            {"color": "green", "value": None}, {"color": "red", "value": 1}]}
        defaults["mappings"] = [{"type": "special", "options": {
            "match": "null", "result": {"text": "N/A", "color": "gray"}}}]
        panel["description"] += "最近24小时失败执行数：0为绿色，非零为红色；无数据为灰色N/A，不表示零失败。"
    if source_title.startswith("E03") and "任务失败" in source_title:
        panel["title"] = "任务失败记录"
    if panel["title"] == "区域容量":
        panel["fieldConfig"]["overrides"] = [override for override in panel["fieldConfig"]["overrides"]
                                               if override["matcher"]["options"] != "region"]
    if "W08" in source_title or "W09" in source_title:
        prefix = "磁盘" if "W08" in source_title else "网卡"
        panel["title"] = prefix + {"设备当前值": "状态", "设备累计计数": "累计计数"}.get(title, title)
        panel["description"] += "按顶部Region、Worker筛选展示；Worker和Region共同区分设备，避免同名设备跨节点合并。"
    split_names = {
        "S02 · Server Running / Deployment期望副本": ["Server 运行副本数", "Server 期望副本数"],
        "E06 · Agent statefulset Ready / Desired": ["Agent StatefulSet 就绪副本数", "Agent StatefulSet 期望副本数"],
        "E06 · Agent daemonset Ready / Desired": ["Agent DaemonSet 就绪节点数", "Agent DaemonSet 期望节点数"],
        "E04 · 成功耗时 P50 / 平均 / P99（无样本 N/A）": ["成功执行耗时 P50", "成功执行平均耗时", "成功执行耗时 P99"],
        "T07 · 所选执行处理量（不是Counter，不做rate）": ["执行已处理字节数", "执行已处理文件数"],
    }
    if source_title in split_names:
        result = []
        for name, target in zip(split_names[source_title], panel["targets"]):
            child = copy.deepcopy(panel)
            child["title"] = name
            child["targets"] = [target]
            child["description"] = name + "。" + panel["description"]
            if name == "执行已处理文件数":
                child["fieldConfig"]["defaults"]["unit"] = "short"
                child["fieldConfig"]["overrides"] = []
            if name == "执行已处理字节数":
                child["fieldConfig"]["defaults"]["unit"] = "bytes"
                child["fieldConfig"]["overrides"] = []
            result.append(child)
        return result
    if source_title.startswith("Collector 启用") or source_title == "S07 · Collector启用" or source_title.startswith("Worker / Business 快照年龄"):
        result = []
        for collector, label in [("worker", "资源"), ("business", "业务")]:
            child = copy.deepcopy(panel)
            child["title"] = label + ("快照年龄" if source_title.startswith("Worker /") else "采集器状态")
            for target in child["targets"]:
                target["expr"] = target["expr"].replace('job="${job}"', f'job="${{job}}",collector="{collector}"')
            result.append(child)
        return result
    return [panel]


def combined():
    dashboard = Dashboard("dataflux-overview", "overview")
    dashboard.model.update({"title": "DataFlux 监控", "description": "DataFlux 业务执行、Worker 资源和 Server 运行监控。",
                            "templating": {"list": combined_variables()}, "links": []})
    groups = []
    trust_panels = []
    current_group = None
    sections = {
        "overview": ["采集状态", "业务总览", "业务趋势"],
        "workers": ["采集状态", "Worker 详情", "磁盘", "网卡"],
        "tasks": ["采集状态", "任务总览", "任务等待与停滞", "执行与分片", "失败记录", "任务库存"],
        "server": ["Kubernetes", "网络流量", "采集状态", "采集与依赖", "事件归并", "诊断清理", "Server 运行", "HTTP 接口", "数据库访问", "gRPC 通信"],
    }
    for kind, source in [("overview", overview()), ("workers", workers()), ("tasks", tasks()), ("server", server())]:
        row_index = -1
        for original in source.panels:
            if original["type"] == "row":
                row_index += 1
                name = sections[kind][row_index]
                current_group = {"name": name, "panels": [], "codes": set()}
                if row_index != 0 or (kind == "server" and name == "Kubernetes"):
                    groups.append(current_group)
                continue
            if original["type"] == "text":
                continue
            if row_index == 0:
                if kind == "overview":
                    trust_panels.extend(presentation_panels(original))
                elif kind == "workers":
                    if current_group["name"] == "采集状态":
                        current_group = {"name": "Worker 总览", "panels": [], "codes": set()}
                        groups.append(current_group)
                    if original["title"].startswith(("采集目标", "Collector", "业务观测", "Worker /")):
                        continue
                elif kind == "tasks":
                    continue
            current_group["codes"].update(re.findall(r"\b[OWTSE]\d{2}\b", original["title"]))
            if kind != "workers" or current_group["name"] != "采集状态":
                current_group["panels"].extend(presentation_panels(original))
    groups.insert(next(index for index, group in enumerate(groups) if group["name"] == "采集与依赖"),
                  {"name": "采集状态", "panels": trust_panels, "codes": set()})
    groups.append(groups.pop(next(index for index, group in enumerate(groups) if group["name"] == "任务库存")))
    summary = next(group for group in groups if group["name"] == "业务总览")
    task_summary = next(group for group in groups if group["name"] == "任务总览")
    cleanup = next(group for group in groups if group["name"] == "诊断清理")
    for panel in summary["panels"][:]:
        if panel["title"] == "取消中执行数":
            task_summary["panels"].append(panel)
            summary["panels"].remove(panel)
        if panel["title"] == "遗漏明细数":
            panel["type"] = "table"
            panel["targets"][0]["format"] = "table"
            panel["options"] = {"showHeader": True, "cellHeight": "sm", "enablePagination": True}
            panel["transformations"] = [{"id": "filterFieldsByName", "options": {"include": {"names": ["kind", "pod", "Value"]}}},
                                         {"id": "organize", "options": {"renameByName": {"kind": "明细类型", "pod": "Server", "Value": "遗漏系列数"}}}]
            cleanup["panels"].append(panel)
            summary["panels"].remove(panel)
    seen = set()
    coverage = {}
    for group in groups:
        panels = []
        for panel in group["panels"]:
            if panel["title"] == "遗漏明细数" and panel["type"] != "table":
                continue
            signature = (panel["title"], json.dumps([target["expr"] for target in panel.get("targets", [])]))
            if signature in seen:
                continue
            seen.add(signature)
            panels.append(panel)
        if not panels:
            continue
        dashboard.row(group["name"])
        row = dashboard.panels[-1]
        row["collapsed"] = group["name"] != "业务总览"
        row_panels = []
        position_x = 0
        position_y = dashboard.position_y
        line_height = 0
        for panel in panels:
            width = 24 if panel["type"] == "table" else 12 if panel["type"] == "timeseries" else 6
            if group["name"] == "任务库存" and panel["title"] == "任务总数":
                width = 24
            if panel["title"] == "Server 内存用量":
                width = 24
            if group["name"] == "Worker 总览" and panel["type"] == "stat":
                width = {"在线 Worker 数": 4, "可调度 Worker 数": 4, "离线 Worker": 4, "速度已知 Worker 数": 4,
                         "速度未知 Worker 数": 4, "已知传输速度": 6, "当前总传输分片数": 6}[panel["title"]]
            if group["name"] == "Worker 总览" and panel["type"] == "gauge":
                width = 8
            if group["name"] == "Worker 详情" and panel["title"] in {"CPU 使用率", "内存使用率", "文件系统使用率"}:
                width = 8
            height = 9 if panel["type"] == "table" else 8 if panel["type"] == "timeseries" else 4
            if position_x + width > 24:
                position_x = 0
                position_y += line_height
                line_height = 0
            panel["id"] = 1000 + sum(item["panels"] for item in coverage.values()) + len(row_panels)
            panel["gridPos"] = {"x": position_x, "y": position_y, "w": width, "h": height}
            position_x = (position_x + width) % 24
            line_height = max(line_height, height)
            row_panels.append(panel)
            if position_x == 0:
                position_y += line_height
                line_height = 0
        if row["collapsed"]:
            row["panels"] = row_panels
        else:
            dashboard.panels.extend(row_panels)
            dashboard.position_y = position_y + line_height
        coverage[group["name"]] = {"panels": len(row_panels), "queries": sum(len(panel.get("targets", [])) for panel in row_panels),
                                   "design_ids": sorted(group["codes"])}
    for group in dashboard.panels:
        for panel in group.get("panels", []):
            if panel["title"] in ("Worker 传输速度", "执行传输速度"):
                selection = "worker" if panel["title"].startswith("Worker") else "execution"
                parameter = "&${region:queryparam}&var-worker_id=$__all" if selection == "worker" else "&var-selected_execution_id="
                panel["links"] = [{"title": "查看全部 Worker" if selection == "worker" else "清除当前选择", "targetBlank": False,
                                   "url": f"/d/dataflux-overview?{LINK_SCOPE}{parameter}"}]
    return dashboard, coverage


def separated():
    source, source_coverage = combined()
    sections = {}
    current_section = None
    for panel in source.panels:
        if panel["type"] == "row":
            current_section = panel["title"]
            sections[current_section] = copy.deepcopy(panel.get("panels", []))
        else:
            sections[current_section].append(copy.deepcopy(panel))
    summary_sections = ["任务库存", "业务总览", "任务总览"]
    summary_order = ["任务总数", "同步任务数", "归档任务数", "预热任务数", "洞察任务数"]
    summary_panels = [panel for panel in sections["任务库存"] if panel["title"] in summary_order]
    summary_panels.sort(key=lambda panel: summary_order.index(panel["title"]))
    for panel in summary_panels:
        panel["gridPos"]["w"] = 6
    execution_stats = Dashboard("dataflux-overview", "overview")
    execution_summary(execution_stats)
    for panel, previous_title in zip(execution_stats.panels, ("任务失败数", "最长执行耗时")):
        panel["id"] = next(item["id"] for name in summary_sections for item in sections[name]
                           if item["title"] == previous_title)
    for panel in execution_stats.panels:
        panel["gridPos"].update({"w": 6, "h": summary_panels[0]["gridPos"]["h"]})
    summary_panels = summary_panels[:1] + execution_stats.panels + summary_panels[1:]
    task_list = Dashboard("dataflux-overview", "tasks")
    current_tasks(task_list)
    task_list_panel = presentation_panels(task_list.panels[0])[0]
    task_list_panel.update({"id": next(panel["id"] for panel in sections["执行与分片"]
                                      if panel["title"] == "执行列表"),
                            "gridPos": {"x": 0, "y": 0, "w": 24, "h": 12}})
    status_distribution = next(panel for panel in sections["任务库存"] if panel["title"] == "任务状态分布")
    status_colors = {
        "pending": ("等待中", "gray"), "importing": ("导入中", "cyan"),
        "running": ("运行中", "blue"), "completed": ("已完成", "green"),
        "failed": ("失败", "red"), "canceling": ("取消中", "orange"),
        "canceled": ("已取消", "dark-gray"), "deleting": ("删除中", "yellow"),
    }
    next_panel_id = max(panel["id"] for panels in sections.values() for panel in panels) + 1
    status_panels = []
    for index, (task_type, title) in enumerate((("sync", "同步任务状态"), ("landing", "归档任务状态"),
                                                ("warmup", "预热任务状态"), ("insight", "洞察任务状态"))):
        panel = copy.deepcopy(status_distribution)
        panel.update({"id": status_distribution["id"] if index == 0 else next_panel_id + index - 1,
                      "title": title, "type": "piechart"})
        panel["gridPos"].update({"w": 6, "h": 8})
        panel["description"] = "当前该类型任务的数据库状态分布，图例展示任务数和该类型内占比，不是所选时间范围内累计结果。包含终态保留记录；状态不等同UI派生阶段。库存每60秒采集，校验150秒新鲜度及有效性；无效或缺失不补零。全部状态为0表示无任务，不生成虚构扇区。"
        inventory = business("tasks", REGION + f',task_type="{task_type}"', "region,task_type,status")
        panel["targets"][0].update({"expr": f"sum by(status) ({inventory})", "legendFormat": "{{status}}",
                                     "instant": True, "range": False})
        panel["fieldConfig"]["defaults"].pop("custom", None)
        panel["fieldConfig"]["defaults"]["decimals"] = 0
        panel["fieldConfig"]["overrides"] = [
            {"matcher": {"id": "byName", "options": status}, "properties": [
                {"id": "displayName", "value": label},
                {"id": "color", "value": {"mode": "fixed", "fixedColor": color}},
            ]} for status, (label, color) in status_colors.items()
        ]
        panel["options"] = {"pieType": "donut", "displayLabels": [],
                            "reduceOptions": {"values": False, "calcs": ["lastNotNull"], "fields": ""},
                            "legend": {"displayMode": "table", "placement": "bottom", "showLegend": True,
                                       "values": ["value", "percent"]},
                            "tooltip": {"mode": "single", "sort": "none"}}
        status_panels.append(panel)
    transferred = copy.deepcopy(summary_panels[0])
    transferred.update({"id": next_panel_id + 3, "title": "传输总字节数",
                        "description": "现存任务最近一轮已落库的逻辑传输字节总量，包含终态保留记录，不是历史累计流量或所选时间范围内增量。有分片时使用任务级分片汇总，否则使用任务结果；两者不叠加。洞察扫描量不计入。重试、重跑和物理删除可使总量下降；分片汇总校准及每60秒库存采集存在延迟，不等同实时进度。Server重启不会清零已落库值。校验库存有效性及150秒新鲜度，缺失或失败为N/A，不补零；需升级Server后才有此指标。"})
    transferred["fieldConfig"]["defaults"].update({"unit": "bytes", "decimals": 2})
    transferred["targets"][0]["expr"] = f'sum({business("task_inventory_transferred_bytes", TASK, "region,task_type,status")})'
    summary_panels.insert(1, transferred)
    sections["业务总览"] = summary_panels + status_panels
    sections["当前任务"] = [task_list_panel]
    source_coverage["业务总览"]["design_ids"] = ["E04"]
    source_coverage["当前任务"] = {"design_ids": ["E01", "T05"]}
    trend_filter = REGION + ',task_type=~"${trend_task_type:regex}",owner=~"${trend_task_owner:regex}",task_id=~"${trend_task_id:regex}"'
    running = detail("task_execution_observable", trend_filter + ',phase=~"transferring|verifying"', "task_name")
    task_identity = f'topk by({EXECUTION_KEYS}) (1, {running})'
    task_speed = f'({speed("task", trend_filter, EXECUTION_KEYS)} * on({EXECUTION_KEYS}) group_left(task_name) (0 * {task_identity} + 1))'
    task_speed = f'label_replace({task_speed}, "task_name", "任务名缺失", "task_name", "^$")'
    task_speed = f'label_replace({task_speed}, "owner_display_name", "未知创建者", "owner_display_name", "^$")'
    for panel in sections["业务趋势"]:
        if panel["title"] == "区域传输速度":
            panel["title"] = "任务传输速度"
            panel["gridPos"].update({"w": 24, "h": 14})
            # 速度序列只在完全可观测且传输/校验阶段有采样；spanNulls 已在 timeseries
            # 全局默认设为 Always（稀疏采样可读），此处无需再单独覆盖。
            panel["options"]["legend"] = {"displayMode": "table", "placement": "right", "showLegend": True,
                                           "width": 480, "calcs": ["mean", "max"]}
            panel["description"] = "逐任务展示各历史采样时刻处于传输或校验阶段的执行速度，不仅限于此刻仍在运行的任务，不按区域汇总Worker速度。右侧图例展示每条曲线在所选时间范围内有效采样点的平均和最大速度；平均值不是传输总字节数除以执行时长，最大值不是采样间隔内未捕获的瞬时峰值，缺失点不按0计入。顶部任务类型和任务ID可多选，默认全部；任务ID候选随所选时间范围和任务类型刷新，仅包含该时段已采集执行身份的任务。两者只影响本图。仅完整可观测的任务发布速度，不可观测或未在传输的时段无采样点，曲线跨空值连接展示（不补零）；连接线不代表该时段真实速度，图例均值/最大值仅统计有效采样点。明细受task配额限制，不作为全量速度总和。"
            panel["description"] += "图例展示任务名、任务类型与创建者姓名；标签缺失时显示任务名缺失或未知创建者，不代表数据库任务确实未命名，不使用IAM编号。同名任务仍保留独立执行身份，不合并曲线。顶部任务创建者显示姓名、按owner身份筛选，仅影响本图与任务ID候选，不影响业务总览或当前任务表。"
            panel["targets"][0].update({"expr": task_speed,
                                          "legendFormat": "{{task_name}} / {{task_type}} / 创建者：{{owner_display_name}}"})
    sections["任务传输趋势"] = [panel for panel in sections["业务趋势"] if panel["title"] == "任务传输速度"]
    source_coverage["任务传输趋势"] = {"design_ids": ["T07"]}
    sections["Worker 总览"] = [panel for panel in sections["Worker 总览"]
                                if panel["title"] not in {"速度已知 Worker 数", "速度未知 Worker 数"}]
    for name in ("磁盘", "网卡"):
        sections["Worker 详情"].extend(sections.pop(name))
        source_coverage["Worker 详情"]["design_ids"] = sorted(set(source_coverage["Worker 详情"]["design_ids"]) |
                                                               set(source_coverage[name]["design_ids"]))
    for panel in sections["Worker 总览"]:
        if panel["title"] == "已知传输速度":
            panel["title"] = "当前总传输速度"
        if panel["type"] == "stat":
            panel["gridPos"]["w"] = 6 if panel["title"] in {"当前总传输速度", "当前总传输分片数"} else 4
    query_count = next(panel for panel in sections["HTTP 接口"] if panel["title"] == "任务查询次数（滚动5m）")
    sections["HTTP 接口"].remove(query_count)
    sections["Server 运行"].append(query_count)
    kubernetes_panels = [panel for panel in sections.pop("Kubernetes") if not panel["title"].startswith("Agent ")]
    sections["Server 运行"].extend(kubernetes_panels)
    diagnostic_panels = {"采集状态": {"抓取状态", "业务采集器状态", "业务数据有效性"}}
    for section_name, keep_titles in diagnostic_panels.items():
        sections["Server 运行"].extend(panel for panel in sections[section_name] if panel["title"] in keep_titles)
    replica_titles = ["Server 运行副本数", "Server 期望副本数", "Server 可用副本数"]
    replica_panels = [next(panel for panel in sections["Server 运行"] if panel["title"] == title)
                      for title in replica_titles]
    replicas = copy.deepcopy(replica_panels[0])
    replicas["title"] = "Server 副本数"
    replicas["description"] = "同卡展示整个Server Deployment的运行、期望和可用副本数，不受顶部副本筛选影响。运行数只统计Server主容器；可用数要求Pod持续Ready达到minReadySeconds，不等于Service就绪端点数。各项独立检查KSM样本0–45秒新鲜度；有效零值显示0，缺失或过期显示N/A。"
    replicas["targets"] = [copy.deepcopy(panel["targets"][0]) for panel in replica_panels]
    for index, (target, label) in enumerate(zip(replicas["targets"], ("运行", "期望", "可用"))):
        target.update({"refId": chr(65 + index), "legendFormat": label})
    gauge_options = {
        "barShape": "rounded", "barWidthFactor": 0.25,
        "effects": {"barGlow": True, "centerGlow": True, "gradient": True},
        "endpointMarker": "glow", "minVizHeight": 75, "minVizWidth": 75,
        "orientation": "auto",
        "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
        "segmentCount": 10, "segmentSpacing": 0.15, "shape": "circle",
        "showThresholdLabels": False, "showThresholdMarkers": False,
        "sizing": "auto", "sparkline": True, "textMode": "auto",
    }
    replicas["type"] = "gauge"
    replicas["options"] = copy.deepcopy(gauge_options)
    replicas["fieldConfig"]["defaults"]["color"] = {"mode": "fixed", "fixedColor": "blue"}
    replicas["fieldConfig"]["overrides"].append({
        "matcher": {"id": "byFrameRefID", "options": "C"},
        "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "green"}}],
    })
    replicas["gridPos"].update({"w": 9, "h": 4})
    status_titles = ["抓取状态", "业务采集器状态", "业务数据有效性"]
    status_panels = [next(panel for panel in sections["Server 运行"] if panel["title"] == title)
                     for title in status_titles]
    for panel in status_panels:
        for target in panel["targets"]:
            target["expr"] = target["expr"].replace('job="${job}"', 'job="${job}",pod=~"${pod}"')
        panel["description"] += "仅展示顶部副本筛选选中的Server Pod；All展示全部副本，缺失不补零。"
        panel["type"] = "gauge"
        panel["options"] = copy.deepcopy(gauge_options)
        panel["options"]["effects"]["gradient"] = False
        panel["options"]["segmentCount"] = 1
        panel["fieldConfig"]["defaults"].update({
            "min": 0, "max": 1, "color": {"mode": "thresholds"},
            "thresholds": {"mode": "absolute", "steps": [
                {"color": "red", "value": None}, {"color": "green", "value": 1},
            ]},
            "mappings": [{"type": "special", "options": {
                "match": "null", "result": {"text": "N/A", "color": "gray"},
            }}],
        })
        panel["gridPos"].update({"w": 5, "h": 4})
    sections["Server 运行"] = [replicas, *status_panels] + [
        panel for panel in sections["Server 运行"] if panel["title"] not in replica_titles + status_titles]
    kubernetes_codes = set(source_coverage["Kubernetes"]["design_ids"]) - {"E06"}
    diagnostic_codes = set().union(*(set(source_coverage[name]["design_ids"])
                                     for name in ("采集状态", "采集与依赖", "事件归并", "诊断清理")))
    source_coverage["Server 运行"]["design_ids"] = sorted(set(source_coverage["Server 运行"]["design_ids"]) |
                                                            kubernetes_codes | diagnostic_codes)
    recovery = Dashboard("dataflux-server-health", "server")
    recovery.panel("最早待核验分配", business("rcd_oldest_unresolved_assignment_seconds", 'pod=~"${pod}"', "namespace"),
                   "timeseries", "s", labels=["{{namespace}}"],
                   description="仍占用 Worker 配额的待核验分配中，最早的 attempt 自创建起经过的时间。统计分片或 attempt 为 unknown 的作业，以及已请求取消但尚无 job ID 的 attempt。超过15分钟并持续5分钟触发告警。仅展示有效业务快照，有效空积压为0。")
    recovery.panels[0]["id"] = max(panel["id"] for panels in sections.values() for panel in panels) + 1
    sections["rclone 恢复"] = recovery.panels
    source_coverage["rclone 恢复"] = {"design_ids": []}
    definitions = [
        ("dataflux-overview", TITLES["dataflux-overview"], ["业务总览", "当前任务", "任务传输趋势"]),
        ("dataflux-worker-resources", TITLES["dataflux-worker-resources"], ["Worker 总览", "Worker 详情"]),
        ("dataflux-server-health", TITLES["dataflux-server-health"], ["Server 运行", "HTTP 接口", "数据库访问", "gRPC 通信", "网络流量", "rclone 恢复"]),
    ]
    dashboards = []
    coverage = {}
    for uid, title, section_names in definitions:
        dashboard = Dashboard(uid, "overview")
        dashboard.model.update({"title": title, "description": title + " 运行监控。",
                                "templating": {"list": combined_variables(select_worker=uid == "dataflux-worker-resources",
                                                                          select_pod=uid == "dataflux-server-health",
                                                                          select_task_trend=uid == "dataflux-overview")},
                                "links": [{"title": TITLES["dataflux-home"], "type": "link",
                                           "url": "/d/dataflux-home?var-datasource=${datasource:percentencode}",
                                           "keepTime": True, "includeVars": False}] +
                                         [{"title": other_title, "type": "link", "url": f"/d/{other_uid}?{LINK_SCOPE}",
                                           "keepTime": True, "includeVars": False} for other_uid, other_title, _ in definitions if other_uid != uid]})
        coverage[uid] = {"title": title, "sections": {}}
        for index, name in enumerate(section_names):
            panels = sections[name]
            dashboard.row(name)
            row = dashboard.panels[-1]
            row["collapsed"] = index != 0
            position_x = 0
            position_y = dashboard.position_y
            line_height = 0
            for panel in panels:
                if uid == "dataflux-worker-resources" and panel["type"] == "timeseries":
                    for target in panel["targets"]:
                        if panel["title"].startswith(("磁盘", "网卡")):
                            target["expr"] = f'label_replace({target["expr"]}, "ip_address", "IP 未知", "ip_address", "^$")'
                        else:
                            target["expr"] = with_worker_ip(target["expr"])
                        target["legendFormat"] = target["legendFormat"].replace("{{worker_id}}", "{{worker_id}} / {{ip_address}}")
                    panel["description"] += "图例显示Worker ID和Agent连接观测IP，容器环境中可能为Pod IP，并非一定是宿主机IP；IP缺失显示IP未知，不隐藏有效曲线。"
                width = panel["gridPos"]["w"]
                height = panel["gridPos"]["h"]
                if position_x + width > 24:
                    position_x = 0
                    position_y += line_height
                    line_height = 0
                panel["gridPos"] = {"x": position_x, "y": position_y, "w": width, "h": height}
                position_x = (position_x + width) % 24
                line_height = max(line_height, height)
                if position_x == 0:
                    position_y += line_height
                    line_height = 0
                for panel_link in panel.get("links", []):
                    panel_link["url"] = panel_link["url"].replace("/d/dataflux-overview?", f"/d/{uid}?")
            if row["collapsed"]:
                row["panels"] = panels
            else:
                dashboard.panels.extend(panels)
                dashboard.position_y = max(panel["gridPos"]["y"] + panel["gridPos"]["h"] for panel in panels)
            coverage[uid]["sections"][name] = {"panels": len(panels), "queries": sum(len(panel.get("targets", [])) for panel in panels),
                                                "design_ids": source_coverage[name]["design_ids"]}
        dashboards.append(dashboard)
    return dashboards, coverage


if __name__ == "__main__":
    generate()
