#!/usr/bin/env python3
import argparse
import copy
import json
import re
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
from html.parser import HTMLParser
from pathlib import Path

from generate import ROOT, TARGET_KEYS, generate


DEFAULTS = {
    "cluster": "example-cluster", "job": "dataflux-metrics", "environment": "example",
    "namespace": "dataflux", "region": ".*", "task_type": ".*", "worker_id": ".*", "pod": ".*",
    "selected_worker_id": "", "selected_execution_id": "", "ksm_service": "kube-state-metrics",
    "server_deployment": "dataflux-server", "agent_statefulset": "dataflux-worker-.*", "agent_daemonset": "dataflux-agent",
    "selected_cluster": "example-cluster", "selected_environment": "example", "selected_namespace": "dataflux",
    "server_container": "dataflux-server",
    "trend_task_type": ".*", "trend_task_owner": ".*", "trend_task_id": ".*",
}


def expand(expression, values):
    def replace(match):
        name, formatting = match.groups()
        value = values[name]
        if name in {"region", "task_type", "worker_id", "pod", "trend_task_type", "trend_task_owner", "trend_task_id"} and value == ".*":
            return value
        if name in {"trend_task_type", "trend_task_owner", "trend_task_id"} and formatting == "regex":
            value = re.sub(r'([.*+?^${}()|\[\]\\])', r'\\\1', value)
        return json.dumps(value, ensure_ascii=False)[1:-1]
    return re.sub(r"\$\{(\w+)(?::(regex|raw))?\}", replace, expression).replace("$__rate_interval", "2m").replace("$__range", "30m")


def read_json(url, payload=None):
    headers = {"Content-Type": "application/json"} if payload else {}
    request = urllib.request.Request(url, json.dumps(payload).encode() if payload else None, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


class NavigationLinks(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links = []
        self.tags = set()

    def handle_starttag(self, tag, attrs):
        self.tags.add(tag)
        if tag == "a":
            self.links.append(dict(attrs))


def validate_home(dashboard, coverage):
    assert dashboard["title"] == "DataFlux Home"
    assert dashboard["templating"]["list"][0]["name"] == "datasource"
    assert len(dashboard["templating"]["list"]) == 1
    assert dashboard["templating"]["list"][0]["regex"] == ""
    assert len(dashboard["panels"]) == 1
    panel = dashboard["panels"][0]
    assert panel["type"] == "text" and panel["options"]["mode"] == "html"
    assert panel["description"] and panel["title"] == ""
    assert panel["gridPos"]["x"] == 0 and panel["gridPos"]["w"] == 24
    assert not panel.get("targets") and not panel.get("datasource")
    parser = NavigationLinks()
    parser.feed(panel["options"]["content"])
    assert parser.tags <= {"div", "a"}
    assert len(parser.links) == 3
    for link, uid in zip(parser.links, ("dataflux-overview", "dataflux-server-health", "dataflux-worker-resources")):
        parsed = urllib.parse.urlsplit(link["href"])
        assert parsed.path == f"/d/{uid}" and not parsed.netloc
        assert urllib.parse.parse_qs(parsed.query) == {
            "var-datasource": ["${datasource:percentencode}"], "from": ["${__from}"], "to": ["${__to}"]}
        assert coverage[uid]["title"] in panel["options"]["content"]
        assert link.get("target", "_self") == "_self"
    assert dashboard["links"] == [{"title": "监控首页", "type": "link", "url": "/d/dataflux-home",
                                    "keepTime": True, "includeVars": False}]
    assert coverage["dataflux-home"]["sections"] == {"监控导航": {"panels": 1, "queries": 0, "design_ids": []}}


def structural():
    paths = sorted((ROOT / "dashboards").glob("*.json"))
    previous = {path: path.read_bytes() for path in [*paths, *(ROOT / "embedded").glob("*.json")]}
    generate()
    assert all(path.read_bytes() == content for path, content in previous.items()), "JSON未同步，请运行generate.py"
    validate_embedded(paths)
    assert [path.name for path in paths] == ["dataflux-home.json", "dataflux-overview.json", "dataflux-server-health.json", "dataflux-worker-resources.json"], "交付导航首页及业务、Server、Worker 三个仪表盘"
    coverage = json.loads((ROOT / "inventory.json").read_text())
    for path in paths:
        dashboard = json.loads(path.read_text())
        assert dashboard.get("refresh") == "", f"{path.name}: 默认自动刷新应关闭"
        assert "observability" not in dashboard.get("tags", []), path.name
        failure_panels = []
        for panel in dashboard["panels"]:
            failure_panels.extend(child for child in [panel, *panel.get("panels", [])]
                                  if child["type"] == "stat" and child["title"] in ("任务失败数", "Remote 失败数"))
        for panel in failure_panels:
            defaults = panel["fieldConfig"]["defaults"]
            assert defaults["color"]["mode"] == "thresholds"
            assert defaults["thresholds"] == {"mode": "absolute", "steps": [
                {"color": "green", "value": None}, {"color": "red", "value": 1}]}
            assert defaults["mappings"] == [{"type": "special", "options": {
                "match": "null", "result": {"text": "N/A", "color": "gray"}}}]
            assert panel["options"]["colorMode"] == "value"
    codes = {code for dashboard in coverage.values() for section in dashboard["sections"].values() for code in section["design_ids"]}
    queries = {}
    uids = set()
    for path in paths:
        dashboard = json.loads(path.read_text())
        assert dashboard["uid"] not in uids
        uids.add(dashboard["uid"])
        if dashboard["uid"] == "dataflux-home":
            validate_home(dashboard, coverage)
            continue
        ids = set()
        names = {item["name"] for item in dashboard["templating"]["list"]}
        visible_variables = [item["name"] for item in dashboard["templating"]["list"] if item.get("hide", 0) == 0]
        expected_visible = {"dataflux-server-health": ["datasource", "pod"],
                            "dataflux-worker-resources": ["datasource", "region", "worker_id"]}.get(dashboard["uid"], ["datasource", "trend_task_type", "trend_task_owner", "trend_task_id"])
        assert visible_variables == expected_visible, visible_variables
        variables = {item["name"]: item for item in dashboard["templating"]["list"]}
        if dashboard["uid"] == "dataflux-server-health":
            pod = variables["pod"]
            assert pod["type"] == "query" and pod["label"] == "副本"
            assert pod["multi"] and pod["includeAll"] and pod["allValue"] == ".*"
            assert pod["current"]["value"] == "$__all" and pod["refresh"] == 2
            assert pod["datasource"]["uid"] == "${datasource}"
            assert pod["definition"] == 'label_values(up{cluster="${cluster}",namespace="${namespace}",job="${job}"}, pod)'
        assert variables["datasource"]["regex"] == ""
        assert variables["cluster"]["datasource"]["uid"] == "${datasource}"
        assert variables["cluster"]["skipUrlSync"] and variables["cluster"]["hide"] == 2
        assert not variables["cluster"]["regex"]
        assert len(dashboard["links"]) == 3
        assert dashboard["links"][0] == {
            "title": "DataFlux Home", "type": "link", "url": "/d/dataflux-home?var-datasource=${datasource:percentencode}",
            "keepTime": True, "includeVars": False}
        for dashboard_link in dashboard["links"]:
            assert dashboard_link["url"].split("?")[0].split("/d/", 1)[1] in coverage
        panels = []
        for panel in dashboard["panels"]:
            panels.append(panel)
            panels.extend(panel.get("panels", []))
        if dashboard["uid"] == "dataflux-overview":
            assert [panel["title"] for panel in dashboard["panels"] if panel["type"] == "row"] == ["业务总览", "当前任务", "任务传输趋势"]
            assert sum(panel["type"] != "row" for panel in panels) == 14
            assert dashboard["panels"][0]["title"] == "业务总览"
            assert dashboard["panels"][0]["collapsed"] is False
            overview_end = next(index for index, panel in enumerate(dashboard["panels"][1:], 1)
                                if panel["type"] == "row")
            overview_panels = dashboard["panels"][1:overview_end]
            summaries = [panel for panel in panels if panel["type"] in {"stat", "gauge"}]
            assert all(panel in overview_panels for panel in summaries)
            assert overview_panels[:len(summaries)] == summaries
            assert len({panel["gridPos"]["y"] for panel in summaries}) == 2
            for position in {panel["gridPos"]["y"] for panel in summaries}:
                assert sum(panel["gridPos"]["w"] for panel in summaries if panel["gridPos"]["y"] == position) == 24
            assert [panel["title"] for panel in summaries] == ["任务总数", "传输总字节数", "任务失败率", "任务平均执行时长",
                                                             "同步任务数", "归档任务数", "预热任务数", "洞察任务数"]
            assert len({panel["gridPos"]["y"] for panel in summaries[:4]}) == 1
            assert len({panel["gridPos"]["h"] for panel in summaries[:4]}) == 1
            assert all(panel["gridPos"]["w"] == 6 for panel in summaries)
            assert summaries[1]["fieldConfig"]["defaults"]["unit"] == "bytes"
            assert summaries[1]["targets"][0]["instant"]
            assert "rate(" not in summaries[1]["targets"][0]["expr"]
            assert "increase(" not in summaries[1]["targets"][0]["expr"]
            for panel in summaries[2:4]:
                assert "$__range" in panel["targets"][0]["expr"]
                assert 'result=~"success|failed"' in panel["targets"][0]["expr"]
                assert "dataflux_business_observation_valid" in panel["targets"][0]["expr"]
            task_row = next(panel for panel in dashboard["panels"] if panel["type"] == "row" and panel["title"] == "当前任务")
            assert task_row["collapsed"] and len(task_row["panels"]) == 1
            task_list = task_row["panels"][0]
            assert task_list["title"] == "当前任务" and task_list["type"] == "table"
            assert task_list["gridPos"]["w"] == 24 and task_list["id"] == 1051
            assert task_list not in overview_panels
            task_targets = task_list["targets"]
            anchor = task_targets[0]["expr"]
            assert "dataflux_task_execution_observable" in anchor and "dataflux_task_queue_wait_seconds" in anchor
            assert "or on(task_id)" in anchor and "task_name,status" in anchor
            assert task_list["transformations"][0] == {
                "id": "joinByField", "options": {"byField": "task_id", "mode": "outer"}}
            organize = task_list["transformations"][-1]["options"]
            assert organize["renameByName"]["task_id"] == "任务 ID"
            visible_fields = [name for name, index in sorted(organize["indexByName"].items(), key=lambda item: item[1])
                              if name != "task_url" and not organize["excludeByName"].get(name)]
            assert [organize["renameByName"].get(name, name) for name in visible_fields] == [
                "任务 ID", "任务名", "任务类型", "创建者", "源区域", "目标区域", "状态", "分片数",
                "已传输文件数", "已传输字节数", "进度", "传输速度"]
            assert len(task_targets) == 6
            assert organize["excludeByName"]["Value #A"]
            for name in ("task_queue_wait_seconds", "task_shards", "task_files_transferred", "task_bytes_transferred",
                         "task_progress_ratio", "task_transfer_speed_bytes_per_second"):
                assert any("dataflux_" + name in target["expr"] for target in task_targets)
            field_overrides = {}
            for override in task_list["fieldConfig"]["overrides"]:
                field_overrides.setdefault(override["matcher"]["options"], {}).update({
                    property["id"]: property["value"] for property in override["properties"]})
            assert field_overrides["进度"]["custom.cellOptions"] == {"type": "gauge", "mode": "basic", "valueDisplayMode": "text"}
            assert field_overrides["进度"]["unit"] == "percentunit"
            assert field_overrides["进度"]["min"] == 0 and field_overrides["进度"]["max"] == 1
            assert field_overrides["状态"]["custom.cellOptions"] == {"type": "color-text"}
            status_values = field_overrides["状态"]["mappings"][0]["options"]
            for status, color in {"pending": "gray", "importing": "blue", "running": "green", "failed": "red"}.items():
                assert status_values[status]["color"] == color
            task_links = [item for override in task_list["fieldConfig"]["overrides"]
                          for property in override["properties"] if property["id"] == "links" for item in property["value"]]
            assert any(item["url"] == "${__data.fields.task_url:raw}" and item["targetBlank"] for item in task_links)
            id_override = next(override for override in task_list["fieldConfig"]["overrides"]
                               if override["matcher"]["options"] == "任务 ID")
            assert {"id": "custom.cellOptions", "value": {"type": "auto"}} in id_override["properties"]
            assert "task_url" not in organize["excludeByName"]
            assert any(override["matcher"]["options"] == "task_url" and
                       {"id": "custom.hidden", "value": True} in override["properties"]
                       for override in task_list["fieldConfig"]["overrides"])
            titles = {panel["title"] for panel in panels}
            assert not titles & {"区域容量", "库存采集有效性", "库存快照年龄", "区域传输速度", "区域未知速度 Worker 数",
                                 "执行无进展", "不可观测执行", "执行列表", "排队任务", "调度等待执行", "任务总览", "任务等待与停滞"}
            status_panels = overview_panels[-4:]
            assert [panel["title"] for panel in status_panels] == ["同步任务状态", "归档任务状态", "预热任务状态", "洞察任务状态"]
            assert len({panel["gridPos"]["y"] for panel in status_panels}) == 1
            for panel, task_type in zip(status_panels, ("sync", "landing", "warmup", "insight")):
                assert panel["type"] == "piechart" and panel["gridPos"]["w"] == 6
                assert panel["options"]["pieType"] == "donut"
                assert panel["options"]["legend"]["values"] == ["value", "percent"]
                target = panel["targets"][0]
                assert target["instant"] and not target["range"] and target["legendFormat"] == "{{status}}"
                assert target["expr"].startswith("sum by(status)") and f'task_type="{task_type}"' in target["expr"]
                colors = {override["matcher"]["options"]: next(prop["value"]["fixedColor"] for prop in override["properties"] if prop["id"] == "color")
                          for override in panel["fieldConfig"]["overrides"]}
                assert colors == {"pending": "gray", "importing": "cyan", "running": "blue", "completed": "green",
                                  "failed": "red", "canceling": "orange", "canceled": "dark-gray", "deleting": "yellow"}
            assert [panel["title"] for panel in dashboard["panels"][-1]["panels"]] == ["任务传输速度"]
            assert not any("selected_execution_id" in target["expr"] for panel in panels for target in panel.get("targets", []))
            running_speed = next(panel for panel in panels if panel["title"] == "任务传输速度")
            assert running_speed["type"] == "timeseries" and len(running_speed["targets"]) == 1
            assert running_speed["gridPos"]["w"] == 24 and running_speed["gridPos"]["h"] == 14
            assert running_speed["options"]["legend"] == {
                "displayMode": "table", "placement": "right", "showLegend": True, "width": 480, "calcs": ["mean", "max"]}
            speed_query = running_speed["targets"][0]["expr"]
            assert "dataflux_task_transfer_speed_bytes_per_second" in speed_query
            assert 'phase=~"transferring|verifying"' in speed_query
            assert "dataflux_task_transfer_speed_observable" in speed_query
            assert "dataflux_worker_" not in speed_query
            assert running_speed["targets"][0]["legendFormat"] == "{{task_name}} / {{task_type}} / 创建者：{{owner_display_name}}"
            assert "group_left(task_name)" in speed_query
            assert "topk by(execution_id,task_id,task_url,region,task_type,source_region,destination_region,owner,owner_display_name)" in speed_query
            assert '"task_name", "任务名缺失", "task_name", "^$"' in speed_query
            assert '"owner_display_name", "未知创建者", "owner_display_name", "^$"' in speed_query
            assert 'task_type=~"${trend_task_type:regex}"' in speed_query
            assert 'owner=~"${trend_task_owner:regex}"' in speed_query
            assert 'task_id=~"${trend_task_id:regex}"' in speed_query
            assert not any("${trend_task_" in target["expr"] for panel in overview_panels + [task_list] for target in panel.get("targets", []))
            assert variables["trend_task_type"]["type"] == "custom" and variables["trend_task_type"]["multi"]
            assert variables["trend_task_type"]["allValue"] == ".*"
            assert {option["value"] for option in variables["trend_task_type"]["options"]} == {"$__all", "sync", "landing", "warmup", "insight"}
            assert variables["trend_task_type"]["label"] == "任务类型"
            creator_selector = variables["trend_task_owner"]
            assert creator_selector["label"] == "任务创建者" and creator_selector["type"] == "query"
            assert creator_selector["multi"] and creator_selector["includeAll"] and creator_selector["allValue"] == ".*"
            assert creator_selector["current"]["value"] == "$__all" and not creator_selector["allowCustomValue"]
            assert creator_selector["regex"] == '/owner="(?<value>[^"]+)".*owner_display_name="(?<text>[^"]+)"/'
            creator_pattern = creator_selector["regex"][1:-1].replace("(?<", "(?P<")
            for owner in ("iam:45237", "iam:45845"):
                match = re.search(creator_pattern, '{owner="' + owner + '", owner_display_name="同名用户"} 1')
                assert match and match.groupdict() == {"text": "同名用户", "value": owner}
            creator_definition = creator_selector["definition"]
            assert 'max by(owner,owner_display_name)' in creator_definition and '[$__range]' in creator_definition
            assert 'task_type=~"${trend_task_type:regex}"' in creator_definition and 'owner!=""' in creator_definition
            assert "${trend_task_owner" not in creator_definition and "${trend_task_id" not in creator_definition
            task_selector = variables["trend_task_id"]
            assert task_selector["label"] == "任务ID" and task_selector["type"] == "query"
            assert task_selector["multi"] and task_selector["includeAll"] and task_selector["allValue"] == ".*"
            assert task_selector["current"]["value"] == "$__all" and not task_selector["allowCustomValue"]
            assert task_selector["regex"] == '/task_id="([^"]+)"/'
            definition = task_selector["definition"]
            assert definition.startswith("query_result(max by(task_id) (count_over_time(")
            assert 'dataflux_task_execution_observable{' in definition and '[$__range]' in definition
            assert 'task_type=~"${trend_task_type:regex}"' in definition and 'task_id!=""' in definition
            assert 'owner=~"${trend_task_owner:regex}"' in definition
            assert 'cluster="${cluster}"' in definition and 'namespace="${namespace}"' in definition and 'job="${job}"' in definition
            assert "${trend_task_id" not in definition
            inventory_panels = [panel for panel in panels if panel["title"] in {
                "任务总数", "传输总字节数", "同步任务数", "归档任务数", "预热任务数", "洞察任务数", "同步任务状态", "归档任务状态", "预热任务状态", "洞察任务状态"}]
            assert len(inventory_panels) == 10
            assert not any(panel["title"] == "创建者任务数" for panel in panels)
            for panel in inventory_panels:
                assert len(panel["targets"]) == 1
                expression = panel["targets"][0]["expr"]
                assert ("dataflux_task_inventory_transferred_bytes" if panel["title"] == "传输总字节数" else "dataflux_tasks") in expression
                assert "dataflux_task_inventory_valid" in expression
                assert 'collector="task_inventory"' in expression and "<= 150" in expression
                assert "dataflux_business_observation_valid" not in expression
                assert "rate(" not in expression and "increase(" not in expression
            for panel in panels:
                if panel["title"] in {"任务失败记录", "Remote 失败记录"}:
                    assert "最近24小时" in panel["description"] and "不是全部历史失败任务" in panel["description"]
                    assert "rate(" not in panel["targets"][0]["expr"]
                for override in panel.get("fieldConfig", {}).get("overrides", []):
                    for property in override["properties"]:
                        if property["id"] == "links":
                            for item in property["value"]:
                                if item["title"] == "打开 DataFlux 任务":
                                    assert item["url"] == "${__data.fields.task_url:raw}"
                for target in panel.get("targets", []):
                    if "dataflux_task_queue_wait_seconds" in target["expr"] or "dataflux_task_execution_failure_timestamp_seconds" in target["expr"]:
                        assert "owner,owner_display_name" in target["expr"]
        if dashboard["uid"] == "dataflux-server-health":
            server_row_indexes = [index for index, panel in enumerate(dashboard["panels"])
                                  if panel["type"] == "row" and panel["title"] == "Server 运行"]
            server_rows = [dashboard["panels"][index] for index in server_row_indexes]
            assert len(server_rows) == 1
            server_start = server_row_indexes[0] + 1
            server_end = next((index for index in range(server_start, len(dashboard["panels"]))
                               if dashboard["panels"][index]["type"] == "row"), len(dashboard["panels"]))
            server_panels = dashboard["panels"][server_start:server_end]
            server_titles = {panel["title"] for panel in server_panels}
            assert {"Server 副本数",
                    "抓取状态", "业务采集器状态", "业务数据有效性"} <= server_titles
            top_panels = server_panels[:4]
            assert [panel["title"] for panel in top_panels] == [
                "Server 副本数", "抓取状态", "业务采集器状态", "业务数据有效性"]
            assert all(panel["type"] == "gauge" and panel["options"]["shape"] == "circle" for panel in top_panels)
            for panel in top_panels[1:]:
                assert len(panel["targets"]) == 1
                expression = panel["targets"][0]["expr"]
                for selector in ('cluster="${cluster}"', 'namespace="${namespace}"', 'job="${job}"', 'pod=~"${pod}"'):
                    assert expression.count(selector) == 1
                assert "vector(0)" not in expression
                if panel["title"] == "业务采集器状态":
                    assert 'collector="business"' in expression
                assert panel["options"]["effects"]["gradient"] is False
                assert panel["options"]["segmentCount"] == 1
                assert panel["options"]["showThresholdMarkers"] is False
                defaults = panel["fieldConfig"]["defaults"]
                assert defaults["min"] == 0 and defaults["max"] == 1
                assert defaults["color"]["mode"] == "thresholds"
                assert defaults["thresholds"] == {"mode": "absolute", "steps": [
                    {"color": "red", "value": None}, {"color": "green", "value": 1}]}
                assert defaults["mappings"] == [{"type": "special", "options": {
                    "match": "null", "result": {"text": "N/A", "color": "gray"}}}]
            assert len({panel["gridPos"]["y"] for panel in top_panels}) == 1
            assert [panel["gridPos"]["x"] for panel in top_panels] == [0, 9, 14, 19]
            assert sum(panel["gridPos"]["w"] for panel in top_panels) == 24
            assert all(panel["gridPos"]["y"] > top_panels[0]["gridPos"]["y"] for panel in server_panels[4:])
            assert not any(panel["type"] == "row" and panel["title"] in {
                "Kubernetes", "采集状态", "采集与依赖", "事件归并", "诊断清理"} for panel in dashboard["panels"])
            assert not server_titles & {"依赖状态", "最老未处理事件年龄", "隔离事件数",
                                        "最老超期记录年龄", "遗漏明细数", "归并错误速率", "清理错误速率"}
            replica_panel = top_panels[0]
            assert len(replica_panel["targets"]) == 3
            assert [target["refId"] for target in replica_panel["targets"]] == ["A", "B", "C"]
            assert [target["legendFormat"] for target in replica_panel["targets"]] == ["运行", "期望", "可用"]
            assert all("${pod}" not in target["expr"] for target in replica_panel["targets"])
            assert "kube_pod_container_status_running" in replica_panel["targets"][0]["expr"]
            assert "kube_deployment_spec_replicas" in replica_panel["targets"][1]["expr"]
            assert replica_panel["fieldConfig"]["defaults"]["color"] == {"mode": "fixed", "fixedColor": "blue"}
            assert {"matcher": {"id": "byFrameRefID", "options": "C"},
                    "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "green"}}]} in replica_panel["fieldConfig"]["overrides"]
            assert not server_titles & {"Server 运行副本数", "Server 期望副本数", "Server 可用副本数"}
            expression = replica_panel["targets"][2]["expr"]
            assert "kube_deployment_status_replicas_available" in expression
            assert "max by(cluster,namespace,deployment)" in expression
            for selector in ('cluster="${cluster}"', 'namespace="${namespace}"', 'service="${ksm_service}"', 'deployment="${server_deployment}"'):
                assert selector in expression
            assert "${pod}" not in expression and "${job}" not in expression
            assert "timestamp(" in expression and ">= 0" in expression and "<= 45" in expression
            assert "vector(0)" not in expression
            assert not any("service_ready_endpoints" in target["expr"] for panel in panels for target in panel.get("targets", []))
            assert not any(panel["title"] in {"gRPC 结束状态", "gRPC 流结束次数", "gRPC 调用时长 P95", "Server 网络"} for panel in panels)
            assert not any("dataflux_grpc_duration_seconds" in target["expr"] or "dataflux_grpc_completed_total" in target["expr"]
                           for panel in panels for target in panel.get("targets", []))
            expected_sections = {"数据库访问": 19, "gRPC 通信": 6, "网络流量": 2}
            for title, count in expected_sections.items():
                rows = [panel for panel in panels if panel["type"] == "row" and panel["title"] == title]
                assert len(rows) == 1 and len(rows[0]["panels"]) == count
                for panel in rows[0]["panels"]:
                    expected_targets = 2 if title == "gRPC 通信" and panel["title"] == "gRPC 消息与帧吞吐" else 1
                    assert panel["type"] == "timeseries" and len(panel["targets"]) == expected_targets
                    expression = panel["targets"][0]["expr"]
                    assert "dataflux_metrics_snapshot" not in expression
                    if title == "gRPC 通信":
                        if any(name in expression for name in ("dataflux_grpc_started_total", "dataflux_grpc_messages_total", "dataflux_grpc_message_bytes_total", "dataflux_grpc_wire_bytes_total")):
                            assert "exported_service" in expression
                        if panel["title"] == "gRPC 消息与帧吞吐":
                            expressions = [target["expr"] for target in panel["targets"]]
                            assert any("dataflux_grpc_message_bytes_total" in query for query in expressions)
                            assert any("dataflux_grpc_wire_bytes_total" in query for query in expressions)
                    if title == "数据库访问":
                        assert panel["options"]["legend"]["placement"] == "right"
                        assert panel["options"]["legend"]["width"] == 360
                        assert not panel["title"].startswith("数据库操作耗时")
                        if panel["title"] == "Redis 平均连接等待":
                            assert panel["fieldConfig"]["defaults"]["unit"] == "ms"
                            assert "1000 *" in expression and "or ((0 * rate(" in expression
                            assert "dataflux_database_pool_waits_total" in expression
                            assert "dataflux_database_pool_wait_duration_seconds_total" in expression
                            assert 'database="redis"' in expression and 'pod=~"${pod}"' in expression
                            assert "> 0" in expression and expression.count("== 0") == 2
                            assert expression.count("timestamp(") == 4 and expression.count("<= 45") == 2
                            assert f"and on({TARGET_KEYS})" in expression and 'up{' in expression
                            assert "vector(0)" not in expression
                        for database, name in (("postgres", "PostgreSQL"), ("redis", "Redis")):
                            if panel["title"].startswith(name + " "):
                                for target in panel["targets"]:
                                    assert f'database="{database}"' in target["expr"]
                                    assert 'pod=~"${pod}"' in target["expr"]
                                assert "{{pool}}" in panel["targets"][0]["legendFormat"]
                            pool_metrics = {"连接数": ("connections", False),
                                            "连接池配置": ("limit", False),
                                            "连接池等待速率": ("waits_total", True),
                                            "连接获取取消速率" if database == "postgres" else "连接池超时速率": ("timeouts_total", True)}
                            for suffix, (metric_name, counter) in pool_metrics.items():
                                if panel["title"] == name + " " + suffix:
                                    assert "dataflux_database_pool_" + metric_name + "{" in expression
                                    assert ("rate(" in expression) == counter
                                    assert panel["fieldConfig"]["defaults"]["unit"] == ("ops" if counter else "short")
                                    if suffix == "连接数":
                                        assert "{{state}}" in panel["targets"][0]["legendFormat"]
                            if panel["title"] in {name + " 操作速率", name + " 错误速率"}:
                                assert f'database="{database}"' in expression
                                assert 'pod=~"${pod}"' in expression and "rate(" in expression
                                assert panel["fieldConfig"]["defaults"]["unit"] == "ops"
                                assert "{{pool}}" in panel["targets"][0]["legendFormat"]
                                assert "{{operation}}" in panel["targets"][0]["legendFormat"]
                                if panel["title"] == name + " 操作速率":
                                    assert "dataflux_database_operations_total" in expression
                                    assert 'operation!~"acquire|connect|prepare"' in expression
                                else:
                                    assert "dataflux_database_errors_total" in expression
                                    assert "operation!~" not in expression
                                    assert "error_type" in expression
                                    assert "{{error_type}}" in panel["targets"][0]["legendFormat"]
                            if panel["title"].startswith(name + " 操作耗时"):
                                assert f'database="{database}"' in expression
                                assert "histogram_quantile(" in expression
                                assert 'pod=~"${pod}"' in expression
                    if title == "网络流量":
                        assert "container_network_" in expression and "kube_replicaset_owner" in expression
                        assert "max by(cluster,namespace,pod,interface)" in expression
                        assert 'container="${server_container}"' not in expression
                if title == "数据库访问":
                    titles = {panel["title"] for panel in rows[0]["panels"]}
                    assert not titles & {"数据库操作速率", "数据库错误速率", "数据库连接数", "数据库连接池配置", "连接池等待速率", "连接池超时与取消"}
                    assert {f"{name} {suffix}" for name in ("PostgreSQL", "Redis")
                            for suffix in ("连接数", "连接池配置", "连接池等待速率")} <= titles
                    assert {"PostgreSQL 连接获取取消速率", "Redis 连接池超时速率", "Redis 等待请求数"} <= titles
                    assert {f"{name} {kind}速率" for name in ("PostgreSQL", "Redis") for kind in ("操作", "错误")} <= titles
                    assert {f"{name} 操作耗时 P{percentile}" for name in ("PostgreSQL", "Redis") for percentile in (95, 99)} <= titles
            http_rows = [panel for panel in panels if panel["type"] == "row" and panel["title"] == "HTTP 接口"]
            assert len(http_rows) == 1
            http_panels = http_rows[0]["panels"]
            assert {panel["title"] for panel in http_panels} == {
                "HTTP QPS", "接口 QPS", "HTTP 响应状态", "接口服务端失败率", "接口客户端错误率",
                "接口耗时 P50", "接口耗时 P95", "接口耗时 P99", "接口平均耗时", "接口并发请求",
                "SSE 连接数", "文件传输请求数"}
            for panel in http_panels:
                assert panel["type"] == "timeseries" and len(panel["targets"]) == 1
                expression = panel["targets"][0]["expr"]
                assert "dataflux_http_" in expression
                assert "dataflux_metrics_snapshot" not in expression
                if panel["title"].startswith("接口"):
                    assert 'request_kind="api"' in expression
                if "in_flight" in expression:
                    assert "rate(" not in expression
                else:
                    assert "[5m]" in expression and "$__rate_interval" not in expression
                assert panel["fieldConfig"]["defaults"]["custom"]["spanNulls"] is True
                if panel["title"] in ("接口 QPS", "HTTP 响应状态"):
                    assert panel["options"]["legend"]["placement"] == "right"
                if panel["title"] in ("接口服务端失败率", "接口客户端错误率"):
                    assert "or on(pod) (0 * sum by(pod) (rate(" in expression
                    assert 'request_kind="api"' not in expression.rsplit("or on(pod)", 1)[1]
                    assert 'max by(pod) (up{' in expression and '}) == 1' in expression
                    assert "vector(0)" not in expression
            assert not any(panel["title"] in ("Server 内存总量", "Server 堆内存", "Server 常驻内存") for panel in panels)
            memory = next(panel for panel in panels if panel["title"] == "Server 内存用量")
            assert memory["type"] == "timeseries" and len(memory["targets"]) == 3
            assert memory["gridPos"]["w"] == 24
            assert [target["legendFormat"] for target in memory["targets"]] == ["堆内存 {{pod}}", "常驻内存 {{pod}}", "总内存用量"]
            assert "go_memstats_heap_alloc_bytes" in memory["targets"][0]["expr"]
            assert "process_resident_memory_bytes" in memory["targets"][1]["expr"]
            assert memory["targets"][2]["expr"].startswith("sum(")
        if dashboard["uid"] == "dataflux-worker-resources":
            for variable_name, label in (("region", "Region"), ("worker_id", "Worker")):
                selector = variables[variable_name]
                assert selector["type"] == "query" and selector["label"] == label
                assert selector["multi"] and selector["includeAll"] and selector["allValue"] == ".*"
                assert selector["current"]["value"] == "$__all" and selector["refresh"] == 2
                assert selector["datasource"]["uid"] == "${datasource}"
            assert variables["region"]["definition"] == 'label_values(dataflux_worker_connected{cluster="${cluster}",namespace="${namespace}",job="${job}"}, region)'
            assert variables["worker_id"]["definition"] == 'label_values(dataflux_worker_connected{cluster="${cluster}",namespace="${namespace}",job="${job}",region=~"${region}"}, worker_id)'
            public_url = variables["worker_public_url"]
            assert public_url["hide"] == 2 and public_url["skipUrlSync"] and public_url["current"] == {}
            assert 'cluster="${cluster}"' in public_url["definition"]
            assert 'dataflux_worker_connected{' in public_url["definition"]
            assert 'worker_url)' in public_url["definition"]
            assert re.match(public_url["regex"][1:-1], "https://example.org/ui/#/workers/w1").group(1) == "https://example.org/ui"
            assert not any(panel["title"] in ("Worker 状态", "Agent 部署") for panel in panels)
            assert "selected_worker_id" not in variables
            assert [panel["title"] for panel in dashboard["panels"] if panel["type"] == "row"] == ["Worker 总览", "Worker 详情"]
            assert not any(panel["title"] in {"资源域状态", "样本序列缺口", "各 Worker 传输分片数"} for panel in panels)
            for panel in panels:
                for target in panel.get("targets", []):
                    assert "selected_worker_id" not in target["expr"]
                    assert 'worker_id=~"${worker_id}"' in target["expr"]
                    assert 'region=~"${region}"' in target["expr"]
                if panel["type"] == "timeseries":
                    for target in panel["targets"]:
                        assert "{{worker_id}}" in target["legendFormat"] and "{{ip_address}}" in target["legendFormat"]
                        assert '"ip_address", "IP 未知", "ip_address", "^$"' in target["expr"]
                        assert len(target["expr"].encode("utf-8")) < 16 * 1024, (panel["title"], "query length budget exceeded")
                        if not panel["title"].startswith(("磁盘", "网卡")):
                            assert "group_left(ip_address)" in target["expr"]
                            assert "or on(worker_id,region)" in target["expr"]
            offline = next(panel for panel in panels if panel["title"] == "离线 Worker")
            assert offline["fieldConfig"]["defaults"]["color"] == {"mode": "fixed", "fixedColor": "gray"}
            table = next(panel for panel in panels if panel["title"] == "Worker 列表")
            worker_links = [item for override in table["fieldConfig"]["overrides"]
                            if override["matcher"].get("options") == "worker_id"
                            for prop in override["properties"] if prop["id"] == "links" for item in prop["value"]]
            assert len(worker_links) == 2
            assert worker_links[0] == {"title": "打开 DataFlux Worker 详情",
                                       "url": "${worker_public_url:raw}/#/workers/${__data.fields.worker_id:percentencode}", "targetBlank": True}
            assert "${region:queryparam}" in worker_links[1]["url"]
            assert "&var-worker_id=${__data.fields.worker_id:percentencode}" in worker_links[1]["url"]
            assert "${worker_id:queryparam}" not in worker_links[1]["url"] and "selected_worker_id" not in worker_links[1]["url"]
            summary = [panel for panel in panels if panel["type"] == "stat" and panel["gridPos"]["y"] == 1]
            assert [panel["title"] for panel in summary] == ["在线 Worker 数", "可调度 Worker 数", "离线 Worker", "当前总传输速度", "当前总传输分片数"]
            assert [panel["gridPos"]["w"] for panel in summary] == [4, 4, 4, 6, 6]
            assert [panel["gridPos"]["x"] for panel in summary] == [0, 4, 8, 12, 18]
            schedulable = summary[1]["targets"][0]["expr"]
            assert 'dataflux_worker_scheduling_state{' in schedulable and 'state="enabled"' in schedulable
            assert 'dataflux_worker_connected{' in schedulable and '* on(worker_id,region)' in schedulable
            assert 'dataflux_metrics_snapshot_last_success_timestamp_seconds{' in schedulable
            shards = next(panel for panel in panels if panel["title"] == "Worker 传输分片数")
            assert shards["type"] == "timeseries"
            overview_panels = [panel for panel in dashboard["panels"] if panel["type"] != "row"]
            detail_panels = next(panel["panels"] for panel in dashboard["panels"] if panel["title"] == "Worker 详情")
            assert shards in detail_panels and shards not in overview_panels
            assert 'worker_id="${selected_worker_id}"' not in shards["targets"][0]["expr"]
            assert "当前节点：" not in shards["description"]
            for title, total_title, metric_name, used_name, capacity_name in [
                ("CPU 使用率", "CPU 总使用率", "cpu_utilization_ratio", "cpu_usage_cores", "cpu_capacity_cores"),
                ("内存使用率", "内存总使用率", "memory_utilization_ratio", "memory_usage_bytes", "memory_capacity_bytes"),
                ("文件系统使用率", "文件系统总使用率", "filesystem_max_used_ratio", "filesystem_used_bytes", "filesystem_capacity_bytes"),
            ]:
                gauge = next(panel for panel in overview_panels if panel["title"] == total_title)
                trend = next(panel for panel in detail_panels if panel["title"] == title)
                assert gauge["type"] == "gauge" and gauge["gridPos"]["w"] == 8
                assert trend["type"] == "timeseries"
                assert gauge["targets"][0]["instant"] and not gauge["targets"][0]["range"]
                assert trend["targets"][0]["range"] and not trend["targets"][0]["instant"]
                expression = gauge["targets"][0]["expr"]
                assert len(expression.encode("utf-8")) < 16 * 1024, (total_title, "query length budget exceeded")
                assert "dataflux_worker_" + used_name in expression and "dataflux_worker_" + capacity_name in expression
                assert 'worker_id="${selected_worker_id}"' not in expression
                assert 'worker_id=~"${worker_id}"' in expression and 'region=~"${region}"' in expression
                assert 'dataflux_worker_resource_domain_state' in expression
                assert "count(" in expression and "sum(" in expression and "and on()" in expression
                assert "avg(" not in expression
                assert "dataflux_worker_" + metric_name in trend["targets"][0]["expr"]
                assert 'worker_id=~"${worker_id}"' in trend["targets"][0]["expr"]
                if title == "文件系统使用率":
                    assert 'capacity_id!=""' in expression
                    assert "max by(capacity_id)" in expression and "min by(capacity_id)" in expression
                    assert "dataflux_worker_filesystem_capacity_complete" in expression
                for panel in [gauge, trend]:
                    assert panel["fieldConfig"]["defaults"]["min"] == 0
                    assert panel["fieldConfig"]["defaults"]["max"] == 1
            ratios = [next(panel for panel in detail_panels if panel["title"] == title)
                      for title in ["CPU 使用率", "内存使用率", "文件系统使用率"]]
            assert len({panel["gridPos"]["y"] for panel in ratios}) == 1
            assert [panel["gridPos"]["x"] for panel in ratios] == [0, 8, 16]
            assert all(panel["gridPos"]["w"] == 8 for panel in ratios)
            assert not any(panel["type"] == "table" for panel in detail_panels)
            assert not any(panel["title"] in {"磁盘状态", "磁盘累计计数", "网卡状态", "网卡累计计数", "CPU 使用核数", "CPU 容量"} for panel in panels)
            capacity_panels = []
            for title, unit, used, capacity in [
                ("CPU 使用与容量", "short", "cpu_usage_cores", "cpu_capacity_cores"),
                ("内存使用与容量", "bytes", "memory_usage_bytes", "memory_capacity_bytes"),
            ]:
                panel = next(panel for panel in detail_panels if panel["title"] == title)
                capacity_panels.append(panel)
                assert panel["type"] == "timeseries" and panel["gridPos"]["w"] == 12
                assert panel["fieldConfig"]["defaults"]["unit"] == unit
                assert len(panel["targets"]) == 2
                for target, metric_name, label in zip(panel["targets"], [used, capacity], ["已使用", "总量"]):
                    assert f'dataflux_worker_{metric_name}' in target["expr"]
                    assert 'worker_id=~"${worker_id}"' in target["expr"] and 'region=~"${region}"' in target["expr"]
                    assert target["legendFormat"].startswith(label)
            assert capacity_panels[0]["gridPos"]["y"] == capacity_panels[1]["gridPos"]["y"]
            for panel in detail_panels:
                if panel["type"] == "timeseries" and panel["title"].startswith(("磁盘", "网卡")):
                    device_id = "device_id" if panel["title"].startswith("磁盘") else "interface_id"
                    for target in panel["targets"]:
                        assert f'and on(worker_id,region,{device_id})' in target["expr"]
                        assert "topk by(worker_id,region) (20," in target["expr"]
                        assert "{{" + device_id + "}}" in target["legendFormat"]
            assert not any(panel["title"] == "宿主机内存使用率" for panel in panels)
            for panel in [summary[-1], shards]:
                assert len(panel["targets"]) == 1
                expression = panel["targets"][0]["expr"]
                assert 'dataflux_worker_transferring_shards{' in expression
                assert 'region=~"${region}"' in expression and 'worker_id=~"${worker_id}"' in expression
                assert 'dataflux_business_observation_valid' in expression
                assert 'shard_transfer_speed' not in expression
            assert not any(panel["title"] in {"速度已知 Worker 数", "速度未知 Worker 数"} for panel in panels)
            rename = table["transformations"][-1]["options"]["renameByName"]
            assert {"在线状态", "调度状态", "IP 地址", "部署方式", "资源压力", "CPU", "内存", "文件系统", "传输分片数", "传输速度"} <= set(rename.values())
            assert not ({"样本状态", "资源可用性", "样本年龄", "时间覆盖", "速度可判断", "业务速度"} & set(rename.values()))
            anchor = table["targets"][0]["expr"]
            assert not any(label in anchor for label in ["sample_state", "availability_state", "coverage_state"])
            assert 'or on(worker_id,region)' in anchor
            for title in ["CPU", "内存", "文件系统", "传输速度"]:
                target = next(target for target in table["targets"] if rename.get("Value #" + target["refId"]) == title)
                assert 'dataflux_metrics_snapshot_last_success_timestamp_seconds{' in target["expr"]
                if title == "传输速度":
                    assert 'dataflux_worker_transfer_speed_observable{' in target["expr"]
                    assert 'dataflux_worker_transfer_speed_bytes_per_second{' in target["expr"]
                else:
                    assert 'dataflux_worker_resource_sample_state{' in target["expr"]
                    assert 'dataflux_worker_resource_domain_state{' in target["expr"]
            shard_column = next(target for target in table["targets"] if rename.get("Value #" + target["refId"]) == "传输分片数")
            assert 'dataflux_worker_transferring_shards{' in shard_column["expr"]
            assert 'worker_id=~"${worker_id}"' in shard_column["expr"] and 'region=~"${region}"' in shard_column["expr"]
            assert shard_column["instant"] and not shard_column["range"]
            overrides = {}
            for item in table["fieldConfig"]["overrides"]:
                overrides.setdefault(item["matcher"]["options"], {}).update({prop["id"]: prop["value"] for prop in item["properties"]})
            for field, values in {"在线状态": [("1", "在线", "green"), ("0", "离线", "gray")],
                                  "调度状态": [("1", "可调度", "green"), ("0", "不可调度", "yellow")],
                                  "部署方式": [("container", "容器", "blue"), ("bare_metal", "裸金属", "purple"), ("unknown", "未知", "gray")]}.items():
                for value, text, color in values:
                    assert overrides[field]["mappings"][0]["options"][value] == {"text": text, "color": color}
                assert overrides[field]["custom.cellOptions"]["type"] == "color-text"
            cpu_column = next(target for target in table["targets"] if rename.get("Value #" + target["refId"]) == "CPU")
            order = table["transformations"][-1]["options"]["indexByName"]
            assert rename["pressure_state"] == "资源压力"
            assert order["pressure_state"] + 1 == order["Value #" + cpu_column["refId"]]
            assert "dataflux_worker_resource_pressure_state{" in anchor and "group_left(pressure_state)" in anchor
            assert '"pressure_state", "$1", "state", "(.*)"' in anchor
            assert "pressure_resource" not in anchor
            assert not any(rename.get("Value #" + target["refId"]) == "资源压力" for target in table["targets"])
            pressure = overrides["资源压力"]
            assert pressure["custom.cellOptions"] == {"type": "color-text"}
            assert pressure["noValue"] == "未知"
            assert pressure["mappings"] == [{"type": "value", "options": {
                "normal": {"text": "正常", "color": "green"}, "high": {"text": "偏高", "color": "orange"},
                "critical": {"text": "过高", "color": "red"}, "recovering": {"text": "恢复中", "color": "orange"},
                "unknown": {"text": "未知", "color": "gray"}}}]
            for title in ["CPU", "内存", "文件系统"]:
                field = overrides[title]
                assert field["unit"] == "percentunit" and field["min"] == 0 and field["max"] == 1
                assert field["custom.cellOptions"] == {"type": "gauge", "mode": "basic", "valueDisplayMode": "text"}
                assert field["color"] == {"mode": "thresholds"}
                assert field["thresholds"] == {"mode": "absolute", "steps": [
                    {"color": "green", "value": None}, {"color": "yellow", "value": 0.8}, {"color": "red", "value": 0.9}]}
                assert field["noValue"] == "N/A"
        assert sum(panel["type"] != "row" for panel in panels) == sum(item["panels"] for item in coverage[dashboard["uid"]]["sections"].values())
        for panel in panels:
            assert panel["id"] not in ids
            ids.add(panel["id"])
            assert panel["gridPos"]["x"] + panel["gridPos"]["w"] <= 24
            assert not re.search(r"\b[OWTSE]\d{2}\b|^\d+[ ·]", panel["title"])
            assert panel["type"] != "text"
            if panel["type"] != "row":
                assert panel["description"]
            if panel["type"] in ("stat", "gauge"):
                expected_targets = 3 if dashboard["uid"] == "dataflux-server-health" and panel["title"] == "Server 副本数" else 1
                assert len(panel["targets"]) == expected_targets
            for transformation in panel.get("transformations", []):
                if transformation["id"] == "joinByField":
                    assert transformation["options"]["mode"] == "outer"
                if transformation["id"] == "filterFieldsByName":
                    assert "owner" not in transformation["options"]["include"].get("pattern", "").strip("^()$").split("|")
            references = set(re.findall(r"\$\{(\w+)(?::\w+)?\}", json.dumps(panel)))
            assert references - {"__from", "__to"} <= names, (path.name, panel["title"], references - names)
            assert set(re.findall(r"/d/([a-z0-9-]+)\?", json.dumps(panel))) <= set(coverage), "面板链接不得跳转到已移除的页面"
            for target in panel.get("targets", []):
                expression = target["expr"]
                assert "vector(0)" not in expression
                assert 'job="dataflux"' not in expression
                assert "testdata" not in json.dumps(target).lower()
                assert target["interval"] == "30s"
                assert ":json}" not in expression
                queries.setdefault(expression, []).append(f'{dashboard["uid"]}:{panel["id"]}:{target["refId"]}')
                if "dataflux_shard_" in expression:
                    assert 'execution_id="${selected_execution_id}"' in expression
                    assert 'execution_id!=""' in expression
                if "dataflux_worker_block_device_" in expression or "dataflux_worker_network_interface_" in expression:
                    if panel["title"] != "Worker 列表":
                        assert 'worker_id!=""' in expression
                        assert 'worker_id=~"${worker_id}"' in expression
                        assert 'cluster="${selected_cluster}"' not in expression
                if panel["type"] == "timeseries":
                    assert target["range"] and not target["instant"]
                else:
                    assert target["instant"] and not target["range"]
        for variable in dashboard["templating"]["list"]:
            if variable["type"] == "query":
                assert variable["refresh"] == (2 if variable["name"] in ("cluster", "selected_worker_id", "pod", "region", "worker_id", "worker_public_url", "trend_task_owner", "trend_task_id") else 1)
                assert not re.search(r"label_values\([^\n]*,\s*(task_id|execution_id|shard_id|attempt_id)\)", variable["definition"])
    known_codes = {f"{prefix}{number:02d}" for prefix, count in [("O", 10), ("W", 9), ("T", 7), ("S", 8), ("E", 9)] for number in range(1, count + 1)}
    assert codes <= known_codes, f"未知设计编号: {codes - known_codes}"
    assert coverage["dataflux-overview"]["sections"]["业务总览"]["design_ids"] == ["E04"]
    assert coverage["dataflux-overview"]["sections"]["当前任务"]["design_ids"] == ["E01", "T05"]
    assert coverage["dataflux-overview"]["sections"]["任务传输趋势"]["design_ids"] == ["T07"]
    for identity in ['node"quoted', "node\\backslash", "node?x=1&y=2", "", "节点"]:
        encoded = expand('worker_id="${selected_worker_id}"', {**DEFAULTS, "selected_worker_id": identity})
        assert json.loads(encoded[len("worker_id="):]) == identity
    for identity in ["", "task_123", "task.a[1]", 'task"quoted', "task\\backslash", "任务(1)"]:
        encoded = expand('task_id=~"${trend_task_id:regex}"', {**DEFAULTS, "trend_task_id": identity})
        pattern = json.loads(encoded.split("=~", 1)[1])
        assert re.fullmatch(pattern, identity)
        assert not re.fullmatch(pattern, "prefix" + identity + "suffix")
        if identity == "task.a[1]":
            assert not re.fullmatch(pattern, "taskXa1")
    for identity in ["iam:45237", "user.name", 'owner"quoted', "owner\\backslash", "用户(1)"]:
        encoded = expand('owner=~"${trend_task_owner:regex}"', {**DEFAULTS, "trend_task_owner": identity})
        pattern = json.loads(encoded.split("=~", 1)[1])
        assert re.fullmatch(pattern, identity)
        assert not re.fullmatch(pattern, "prefix" + identity + "suffix")
    return paths, queries


def validate_vm(base, queries, values, output, range_queries=False, at=None):
    report = []
    now = at or int(time.time())
    for index, (expression, panels) in enumerate(queries.items(), 1):
        expanded = expand(expression, values)
        endpoint = "query_range" if range_queries else "query"
        parameters = {"query": expanded, "time": now}
        if range_queries:
            parameters = {"query": expanded, "start": now - 1800, "end": now, "step": "30s"}
        url = base.rstrip("/") + "/api/v1/" + endpoint + "?" + urllib.parse.urlencode(parameters)
        started = time.monotonic()
        item = {"panels": panels, "expression": expanded}
        try:
            result = read_json(url)
            assert result.get("status") == "success", result
            assert not result.get("isPartial", False), "VM返回部分结果"
            item.update({"status": "success", "series": len(result["data"]["result"]), "warnings": result.get("warnings", [])})
        except (urllib.error.URLError, AssertionError, KeyError) as error:
            item.update({"status": "error", "error": str(error)})
        item["elapsed_ms"] = round((time.monotonic() - started) * 1000, 2)
        report.append(item)
        if index % 25 == 0:
            print(f"validated {index}/{len(queries)}", flush=True)
    summary = {"checked_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "endpoint": base,
               "mode": "range" if range_queries else "instant", "evaluated_at": now, "variables": values,
               "queries": len(report), "errors": sum(item["status"] == "error" for item in report),
               "nonempty": sum(item.get("series", 0) > 0 for item in report), "results": report}
    timings = sorted(item["elapsed_ms"] for item in report)
    summary["latency_ms"] = {"median": statistics.median(timings), "p95": timings[int((len(timings) - 1) * .95)], "max": max(timings)}
    Path(output).write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({key: value for key, value in summary.items() if key != "results"}, ensure_ascii=False, indent=2))
    assert summary["errors"] == 0, f"查询失败，详见{output}"


def import_local(base, paths):
    for path in paths:
        dashboard = json.loads(path.read_text())
        result = read_json(base.rstrip("/") + "/api/dashboards/db", {"dashboard": dashboard, "overwrite": True})
        assert result["status"] == "success", result
        print("imported", result["uid"])


def validate_embedded(paths):
    embedded_paths = sorted((ROOT / "embedded").glob("*.json"))
    originals = {path.stem: json.loads(path.read_text()) for path in paths if path.stem != "dataflux-home"}
    assert [path.stem for path in embedded_paths] == sorted(uid + "-embed" for uid in originals)

    def normalize(value):
        if isinstance(value, dict):
            return {key: normalize(child) for key, child in value.items()}
        if isinstance(value, list):
            return [normalize(child) for child in value]
        if isinstance(value, str) and value.startswith("/d/"):
            uid = value.split("?", 1)[0][3:]
            suffix = "&kiosk=1&hideLogo=1&theme=light&refresh="
            assert uid.endswith("-embed") and uid[:-6] in originals, value
            assert value.endswith(suffix), value
            return value.replace(uid, uid[:-6], 1)[:-len(suffix)]
        return value

    for path in embedded_paths:
        dashboard = json.loads(path.read_text())
        original = originals[dashboard["uid"][:-6]]
        assert dashboard["title"] == original["title"] + " · Embedded"
        assert dashboard["links"] == []
        assert dashboard["refresh"] == ""
        datasource = next(item for item in dashboard["templating"]["list"] if item["name"] == "datasource")
        assert datasource["hide"] == 2 and not datasource.get("skipUrlSync", False)
        comparable = copy.deepcopy(dashboard)
        comparable.update({key: original[key] for key in ("uid", "title", "description")})
        comparable["links"] = []
        for item in comparable["templating"]["list"]:
            if item["name"] == "datasource":
                item["hide"] = 0
        expected = copy.deepcopy(original)
        expected["links"] = []
        assert normalize(comparable) == expected, f"{path.name}: 嵌入版不应改变指标查询或面板布局"


def main():
    parser = argparse.ArgumentParser(description="校验Grafana交付物；默认仅本地结构检查，不访问网络")
    parser.add_argument("--vm-url", help="Prometheus兼容查询根路径，例如https://host/select/0/prometheus")
    parser.add_argument("--grafana-url", help="仅用于授权的临时匿名Grafana导入验证")
    parser.add_argument("--output", default="/tmp/dataflux-grafana-query-validation.json")
    parser.add_argument("--range", action="store_true", help="验证30分钟range，默认验证instant")
    parser.add_argument("--at", type=int, help="固定验证时间Unix秒，默认当前时间")
    for name, default in DEFAULTS.items():
        parser.add_argument("--" + name.replace("_", "-"), default=default)
    arguments = parser.parse_args()
    paths, queries = structural()
    print(f"结构检查通过：{len(paths)} dashboard + 3 embedded, {len(queries)} unique queries")
    if arguments.vm_url:
        validate_vm(arguments.vm_url, queries, {name: getattr(arguments, name) for name in DEFAULTS}, arguments.output, arguments.range, arguments.at)
    if arguments.grafana_url:
        import_local(arguments.grafana_url, paths)


if __name__ == "__main__":
    main()
