package dmctl

import (
	"bytes"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

func renderWorkerOutput(result any, columns ...string) []byte {
	worker, _ := result.(map[string]any)
	switch columns[0] {
	case "worker_list":
		items, _ := result.([]any)
		if len(items) == 0 {
			return []byte("暂无工作节点\n")
		}
		rows := make([]any, 0, len(items))
		for _, item := range items {
			object, _ := item.(map[string]any)
			row := workerDisplayCopy(object)
			row["worker_id"] = object["id"]
			rows = append(rows, row)
		}
		data := renderTable(rows, "worker_id", "ip_address", "region", "pool", "connection_state", "scheduling_state", "health_state", "active_shards", "effective_max_shards", "agent_version", "rclone_version")
		return fmt.Appendf(data, "共 %d 个工作节点\n", len(items))
	case "worker_details":
		return renderWorkerDetails(worker)
	case "worker_resources":
		return renderWorkerResources(worker)
	case "worker_action":
		var buffer bytes.Buffer
		messages := map[string]string{"enable": "已启用新分片调度", "disable": "已禁用新分片调度（不影响正在执行的分片）", "update": "配置已更新", "delete": "已删除掉线注册记录"}
		fmt.Fprintf(&buffer, "✓ 工作节点 %s：%s\n", cell(columns[2]), messages[columns[1]])
		if columns[1] != "delete" {
			view := workerDisplayCopy(worker)
			var rows []taskDisplayField
			title := "调度设置"
			if columns[1] == "update" {
				title = "工作节点配置"
			}
			workerSection(&rows, view, title, "region pool scheduling_state active_shards effective_max_shards max_shards")
			renderTaskDetailFields(&buffer, rows, "")
		}
		return buffer.Bytes()
	default:
		return renderTable(result)
	}
}

func workerDisplayCopy(worker map[string]any) map[string]any {
	view := make(map[string]any, len(worker)+1)
	for key, value := range worker {
		view[key] = value
	}
	view["effective_max_shards"], _ = tableField(worker, "effective_max_shards")
	if view["pool"] == nil || view["pool"] == "" {
		view["pool"] = "-"
	}
	return view
}

func renderWorkerDetails(worker map[string]any) []byte {
	view := workerDisplayCopy(worker)
	view["worker_id"] = view["id"]
	delete(view, "id")
	if view["connection_state"] != nil {
		delete(view, "status")
	}
	if view["scheduling_state"] != nil {
		delete(view, "scheduling_disabled")
	}
	summary, _ := view["resource_summary"].(map[string]any)
	delete(view, "resource_summary")
	var rows []taskDisplayField
	workerSection(&rows, view, "基本信息", "worker_id ip_address region pool agent_version rclone_version rc_addr last_seen")
	workerSection(&rows, view, "连接与调度", "connection_state scheduling_state health_state status scheduling_disabled active_shards effective_max_shards max_shards scheduling_reason health_reason")
	workerSection(&rows, view, "挂载与告警", "warnings local_mount_points local_mount_checked_at local_mount_check_error")
	workerSummary(&rows, summary, false)
	workerSection(&rows, view, "连接与配置", "node_uid agent_epoch connection_id rclone_instance_id agent_protocol_version agent_capabilities effective_config_version pending_config_version metrics_sampled_at revision")
	workerRemaining(&rows, view, "其他信息")
	var buffer bytes.Buffer
	renderTaskDetailFields(&buffer, rows, "")
	return buffer.Bytes()
}

func workerSummary(rows *[]taskDisplayField, summary map[string]any, full bool) {
	view := make(map[string]any, len(summary))
	for key, value := range summary {
		view[key] = value
	}
	workerSection(rows, view, "资源概览", "environment cgroup_mode sample_state availability_state coverage_state pressure_state pressure_recovering_from connected resource_observation_degradation_reason")
	workerSection(rows, view, "CPU 与内存", "cpu_usage_cores cpu_capacity_cores cpu_utilization_ratio cpu_throttled_ratio service_cpu_usage_cores service_cpu_capacity_cores service_cpu_utilization_ratio rclone_cpu_usage_cores memory_utilization_ratio host_memory_utilization_ratio")
	workerSection(rows, view, "磁盘与网络概览", "disk_busy_ratio network_utilization_ratio filesystem_max_used_ratio filesystem_min_available_bytes")
	workerSection(rows, view, "系统负载", "host_load1 host_load5 host_load15")
	workerSection(rows, view, "采样信息", "sampled_at received_at age_seconds window_valid_duration_seconds resource_sequence collection_error_count")
	if !full {
		workerSection(rows, view, "采集告警", "resource_errors")
	}
	delete(view, "resource_errors")
	workerRemaining(rows, view, "其他资源信息")
}

func renderWorkerResources(response map[string]any) []byte {
	summary, _ := response["resource_summary"].(map[string]any)
	snapshot, _ := response["snapshot"].(map[string]any)
	summary = snapshotCopy(summary)
	for _, key := range []string{"environment", "cgroup_mode", "sampled_at", "resource_sequence"} {
		if summary[key] == nil && snapshot[key] != nil {
			summary[key] = snapshot[key]
		}
	}
	var rows []taskDisplayField
	workerSummary(&rows, summary, true)
	var buffer bytes.Buffer
	renderTaskDetailFields(&buffer, rows, "")
	workerMemoryTable(&buffer, snapshot)
	workerDiskTable(&buffer, response, snapshot)
	workerNetworkTable(&buffer, response, snapshot)
	workerFilesystemTable(&buffer, snapshot)
	rows = nil
	if info, ok := snapshot["rclone_info"].(map[string]any); ok {
		view := snapshotCopy(info)
		workerSection(&rows, view, "rclone 传输", "transfer_speed_bytes_per_second bytes_transferred_total transfers_completed_total transfers_in_progress transfers_pending retry_errors last_error")
		workerRemaining(&rows, view, "rclone 配置")
	}
	if process := workerObject(workerObject(snapshot["rclone_process"])["process"]); len(process) > 0 {
		workerSection(&rows, snapshotCopy(process), "rclone 进程", "pid threads resident_memory_bytes read_bytes_total write_bytes_total")
	}
	errors, _ := summary["resource_errors"].([]any)
	if len(errors) == 0 {
		errors = workerSnapshotErrors(snapshot)
	}
	if len(errors) > 0 {
		workerSection(&rows, map[string]any{"resource_errors": errors}, "采集告警", "resource_errors")
	}
	workerSection(&rows, snapshotCopy(snapshot), "快照信息", "schema_version configured_sample_interval_milliseconds topology_generation truncated")
	if len(rows) > 0 && buffer.Len() > 0 {
		buffer.WriteByte('\n')
	}
	renderTaskDetailFields(&buffer, rows, "")
	if buffer.Len() == 0 {
		buffer.WriteString("暂无资源采样；工作节点尚未上报可用的资源数据。\n")
	}
	buffer.WriteString("\n完整资源快照及累计计数：使用 -o json 或 -o yaml 查看。\n")
	return buffer.Bytes()
}

func workerSection(rows *[]taskDisplayField, source map[string]any, title, keys string) {
	var fields []taskDisplayField
	for _, key := range strings.Fields(keys) {
		value, present := source[key]
		delete(source, key)
		if !present || value == nil || value == "" {
			continue
		}
		if values, ok := value.([]any); ok && len(values) == 0 {
			continue
		}
		var lines detailTextLines
		for _, line := range workerValueLines(key, value) {
			lines = append(lines, strings.Split(displayWidthCondition.Wrap(line, 88), "\n")...)
		}
		fields = append(fields, taskDisplayField{workerLabel(key), lines})
	}
	if len(fields) > 0 {
		*rows = append(*rows, taskDisplayField{title, detailSectionValue{}})
		*rows = append(*rows, fields...)
	}
}

func workerRemaining(rows *[]taskDisplayField, view map[string]any, title string) {
	keys := make([]string, 0, len(view))
	for key := range view {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	workerSection(rows, view, title, strings.Join(keys, " "))
}

func snapshotCopy(source map[string]any) map[string]any {
	result := make(map[string]any, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}

func workerObject(value any) map[string]any {
	object, _ := value.(map[string]any)
	return object
}

func workerValueLines(key string, value any) []string {
	switch value := value.(type) {
	case map[string]any:
		if strings.HasSuffix(key, "_at") {
			return []string{workerTimestamp(value)}
		}
		var lines []string
		for _, field := range sortedTaskDetailFields(value) {
			parts := workerValueLines(field.key, field.value)
			lines = append(lines, cell(workerLabel(field.key))+": "+parts[0])
			for _, part := range parts[1:] {
				lines = append(lines, "  "+part)
			}
		}
		if len(lines) == 0 {
			return []string{"-"}
		}
		return lines
	case []any:
		var lines []string
		for _, item := range value {
			parts := workerValueLines(key, item)
			lines = append(lines, "- "+parts[0])
			for _, part := range parts[1:] {
				lines = append(lines, "  "+part)
			}
		}
		if len(lines) == 0 {
			return []string{"-"}
		}
		return lines
	case bool:
		if value {
			return []string{"是"}
		}
		return []string{"否"}
	default:
		return []string{workerCell(key, value)}
	}
}

func workerTimestamp(value map[string]any) string {
	seconds, err := strconv.ParseInt(cell(value["seconds"]), 10, 64)
	if err != nil {
		return "-"
	}
	nanos := int64(0)
	if value["nanos"] != nil {
		nanos, err = strconv.ParseInt(cell(value["nanos"]), 10, 64)
		if err != nil || nanos < 0 || nanos >= int64(time.Second) {
			return "-"
		}
	}
	return time.Unix(seconds, nanos).UTC().Format("2006-01-02 15:04:05Z07:00")
}

func workerCell(key string, value any) string {
	if value == nil || value == "" {
		return tableCell(key, value)
	}
	text := cell(value)
	if label, ok := workerEnums[key][text]; ok {
		return label
	}
	if key == "max_shards" && text == "0" {
		return "跟随全局默认"
	}
	if key == "resource_observation_degradation_reason" && text == "resource_metrics_v2_not_negotiated" {
		return "Agent 未启用资源监控 v2"
	}
	if strings.HasSuffix(key, "_bytes") || strings.HasSuffix(key, "_bytes_total") || key == "bytes_transferred_total" {
		return formatByteCount(text)
	}
	if strings.HasSuffix(key, "_ratio") || key == "receive" || key == "transmit" {
		return formatMetricNumber(value, 100, "%")
	}
	if strings.HasSuffix(key, "_bytes_per_second") {
		return formatByteRate(value)
	}
	if strings.HasSuffix(key, "_cores") {
		return formatMetricNumber(value, 1, " 核")
	}
	if key == "age_seconds" || key == "window_valid_duration_seconds" {
		return formatMetricNumber(value, 1, " 秒")
	}
	if key == "configured_sample_interval_milliseconds" {
		return formatMetricNumber(value, .001, " 秒")
	}
	if strings.HasPrefix(key, "host_load") {
		return formatMetricNumber(value, 1, "")
	}
	return tableCell(key, value)
}

var workerLabels = map[string]string{
	"environment": "运行环境", "max_shards": "配置分片上限", "node_uid": "节点 UID", "connection_id": "连接 ID",
	"health_reason": "健康说明", "scheduling_reason": "调度说明", "scheduling_disabled": "已禁用调度", "rclone_instance_id": "rclone 实例 ID",
	"user": "RC 用户名", "error_code": "错误码", "error_message": "错误信息", "state": "采集状态",
	"host": "主机", "service_cgroup": "工作节点服务", "rclone_process": "rclone 进程", "cpu_status": "CPU 采集", "memory_status": "内存采集", "process_status": "进程采集",
	"filesystems": "文件系统", "block_devices": "磁盘", "network_interfaces": "网卡", "host_load": "系统负载", "status": "状态",
	"agent_protocol_version": "Agent 协议版本", "agent_capabilities": "Agent 能力", "revision": "版本号",
	"local_mount_points": "本地挂载点", "local_mount_checked_at": "挂载检查时间", "local_mount_check_error": "挂载检查错误",
	"effective_config_version": "生效配置版本", "pending_config_version": "待应用配置版本", "metrics_sampled_at": "指标采样时间",
	"warnings": "告警", "sample_state": "采样状态", "availability_state": "数据可用性", "coverage_state": "窗口覆盖度",
	"pressure_state": "资源压力", "pressure_recovering_from": "恢复前压力", "connected": "连接正常", "cgroup_mode": "Cgroup 模式",
	"resource_observation_degradation_reason": "资源监控降级原因", "received_at": "接收时间", "sampled_at": "采样时间",
	"age_seconds": "距接收时间", "window_valid_duration_seconds": "窗口有效时长", "resource_sequence": "采样序号",
	"collection_error_count": "采集错误数", "resource_errors": "采集错误", "cpu_usage_cores": "CPU 使用核心数",
	"cpu_capacity_cores": "CPU 可用核心数", "cpu_utilization_ratio": "CPU 使用率", "cpu_throttled_ratio": "CPU 限流率",
	"service_cpu_usage_cores": "服务 CPU 使用核心数", "service_cpu_capacity_cores": "服务 CPU 可用核心数",
	"service_cpu_utilization_ratio": "服务 CPU 使用率", "rclone_cpu_usage_cores": "rclone CPU 使用核心数",
	"memory_utilization_ratio": "内存使用率", "host_memory_utilization_ratio": "主机内存使用率",
	"disk_busy_ratio": "磁盘最高忙碌率", "network_utilization_ratio": "网络使用率", "filesystem_max_used_ratio": "文件系统最高使用率",
	"filesystem_min_available_bytes": "文件系统最小可用空间", "host_load1": "负载 (1 分钟)", "host_load5": "负载 (5 分钟)", "host_load15": "负载 (15 分钟)",
	"schema_version": "快照版本", "configured_sample_interval_milliseconds": "采样间隔", "topology_generation": "资源拓扑版本", "truncated": "快照已截断",
	"binary": "rclone 程序", "config_file": "配置文件", "log_file": "日志文件", "log_level": "日志级别", "rc_address": "RC 地址", "supervise": "进程托管",
	"transfer_speed_bytes_per_second": "传输速率", "bytes_transferred_total": "累计传输量", "transfers_completed_total": "已完成传输数",
	"transfers_in_progress": "正在传输数", "transfers_pending": "等待传输数", "retry_errors": "重试错误数",
	"pid": "进程 ID", "threads": "线程数", "resident_memory_bytes": "常驻内存", "read_bytes_total": "累计读取量", "write_bytes_total": "累计写入量",
	"domain": "资源域", "scope_id": "资源范围", "code": "错误码", "message": "错误信息",
}

func workerLabel(key string) string {
	if label, ok := workerLabels[key]; ok {
		return label
	}
	return fieldLabel(key)
}

var workerEnums = map[string]map[string]string{
	"environment":              {"0": "未指定", "1": "容器", "2": "裸金属", "3": "未知", "RESOURCE_ENVIRONMENT_UNSPECIFIED": "未指定", "RESOURCE_ENVIRONMENT_CONTAINER": "容器", "RESOURCE_ENVIRONMENT_BARE_METAL": "裸金属", "RESOURCE_ENVIRONMENT_UNKNOWN": "未知"},
	"cgroup_mode":              {"0": "未指定", "1": "未使用", "2": "v1", "3": "v2", "4": "混合模式", "5": "未知", "CGROUP_MODE_UNSPECIFIED": "未指定", "CGROUP_MODE_NONE": "未使用", "CGROUP_MODE_V1": "v1", "CGROUP_MODE_V2": "v2", "CGROUP_MODE_HYBRID": "混合模式", "CGROUP_MODE_UNKNOWN": "未知"},
	"sample_state":             {"fresh": "实时", "aging": "较旧", "stale": "已过期", "missing": "无采样"},
	"availability_state":       {"complete": "完整", "partial": "部分可用", "unavailable": "不可用"},
	"coverage_state":           {"complete": "完整", "sufficient": "充足", "partial": "部分覆盖", "insufficient": "不足"},
	"pressure_state":           {"normal": "正常", "high": "偏高", "critical": "严重", "recovering": "恢复中", "unknown": "未知"},
	"pressure_recovering_from": {"normal": "正常", "high": "偏高", "critical": "严重", "unknown": "未知"},
	"state":                    {"0": "未指定", "1": "可用", "2": "不可用", "3": "不适用", "COLLECTION_STATE_AVAILABLE": "可用", "COLLECTION_STATE_UNAVAILABLE": "不可用", "COLLECTION_STATE_NOT_APPLICABLE": "不适用", "COLLECTION_STATE_UNSPECIFIED": "未指定"},
	"domain":                   {"0": "未指定", "1": "CPU", "2": "内存", "3": "进程", "4": "文件系统", "5": "磁盘", "6": "网络", "7": "rclone", "RESOURCE_DOMAIN_UNSPECIFIED": "未指定", "RESOURCE_DOMAIN_CPU": "CPU", "RESOURCE_DOMAIN_MEMORY": "内存", "RESOURCE_DOMAIN_PROCESS": "进程", "RESOURCE_DOMAIN_FILESYSTEM": "文件系统", "RESOURCE_DOMAIN_BLOCK_DEVICE": "磁盘", "RESOURCE_DOMAIN_NETWORK": "网络", "RESOURCE_DOMAIN_RCLONE": "rclone", "HOST_LOAD": "系统负载"},
	"code":                     {"0": "未指定", "1": "权限不足", "2": "不支持", "3": "不存在", "4": "解析失败", "5": "资源拓扑变化", "6": "临时 I/O 错误", "7": "已截断", "8": "未知", "COLLECTION_ERROR_CODE_UNSPECIFIED": "未指定", "COLLECTION_ERROR_CODE_PERMISSION_DENIED": "权限不足", "COLLECTION_ERROR_CODE_NOT_SUPPORTED": "不支持", "COLLECTION_ERROR_CODE_NOT_FOUND": "不存在", "COLLECTION_ERROR_CODE_PARSE_ERROR": "解析失败", "COLLECTION_ERROR_CODE_TOPOLOGY_CHANGED": "资源拓扑变化", "COLLECTION_ERROR_CODE_TRANSIENT_IO": "临时 I/O 错误", "COLLECTION_ERROR_CODE_TRUNCATED": "已截断", "COLLECTION_ERROR_CODE_UNKNOWN": "未知"},
}
