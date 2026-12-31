package dmctl

import (
	"bytes"
	"slices"
	"strconv"
)

func workerMemoryTable(buffer *bytes.Buffer, snapshot map[string]any) {
	var rows []any
	for _, scope := range []struct{ key, label string }{{"host", "主机"}, {"service_cgroup", "工作节点服务"}, {"rclone_process", "rclone 进程"}} {
		object := workerObject(snapshot[scope.key])
		memory := workerObject(object["memory"])
		process := workerObject(object["process"])
		if len(memory) == 0 && process["resident_memory_bytes"] == nil {
			continue
		}
		used, status := memory["current_bytes"], object["memory_status"]
		if used == nil && process["resident_memory_bytes"] != nil {
			used, status = process["resident_memory_bytes"], object["process_status"]
		}
		capacity := workerCell("limit_bytes", memory["limit_bytes"])
		if memory["total_bytes"] != nil {
			capacity = workerCell("total_bytes", memory["total_bytes"])
		} else if cell(memory["limit_kind"]) == "2" || memory["limit_kind"] == "LIMIT_KIND_UNLIMITED" {
			capacity = "无上限"
		}
		rows = append(rows, map[string]any{
			"范围": scope.label, "已用内存": workerCell("current_bytes", used), "工作集": workerCell("working_set_bytes", memory["working_set_bytes"]),
			"缓存": workerCell("cache_bytes", memory["cache_bytes"]), "容量/上限": capacity,
			"可用内存": workerCell("available_bytes", memory["available_bytes"]), "OOM 次数": memory["oom_total"], "采集状态": workerCollectionState(status),
		})
	}
	renderSectionTable(buffer, "内存", rows, "范围", "已用内存", "工作集", "缓存", "容量/上限", "可用内存", "OOM 次数", "采集状态")
}

func workerDiskTable(buffer *bytes.Buffer, response, snapshot map[string]any) {
	busy := workerObject(response["block_device_busy_ratios"])
	rates := workerObject(response["block_device_rates"])
	devices := workerResourceDevices(snapshot["block_devices"], "device_id", busy, rates)
	var rows []any
	for _, field := range sortedTaskDetailFields(devices) {
		device := workerObject(field.value)
		rate := workerObject(rates[field.key])
		rows = append(rows, map[string]any{
			"设备": field.key, "忙碌率": workerCell("disk_busy_ratio", busy[field.key]),
			"读取速率": formatByteRate(rate["read_bytes_per_second"]), "写入速率": formatByteRate(rate["write_bytes_per_second"]),
			"读 IOPS": formatMetricNumber(rate["read_iops"], 1, ""), "写 IOPS": formatMetricNumber(rate["write_iops"], 1, ""),
			"采集状态": workerCollectionState(device["status"]),
		})
	}
	renderSectionTable(buffer, "磁盘 I/O", rows, "设备", "忙碌率", "读取速率", "写入速率", "读 IOPS", "写 IOPS", "采集状态")
}

func workerNetworkTable(buffer *bytes.Buffer, response, snapshot map[string]any) {
	rates := workerObject(response["network_interface_rates"])
	loss := workerObject(response["network_packet_loss_rates"])
	devices := workerResourceDevices(snapshot["network_interfaces"], "interface_id", rates, loss)
	var rows []any
	for _, field := range sortedTaskDetailFields(devices) {
		device := workerObject(field.value)
		rate, packetLoss := workerObject(rates[field.key]), workerObject(loss[field.key])
		rows = append(rows, map[string]any{
			"网卡": field.key, "接收速率": formatByteRate(rate["receive_bytes_per_second"]), "发送速率": formatByteRate(rate["transmit_bytes_per_second"]),
			"接收包/秒": formatMetricNumber(rate["receive_packets_per_second"], 1, ""), "发送包/秒": formatMetricNumber(rate["transmit_packets_per_second"], 1, ""),
			"接收丢包率": workerCell("receive", packetLoss["receive"]), "发送丢包率": workerCell("transmit", packetLoss["transmit"]),
			"采集状态": workerCollectionState(device["status"]),
		})
	}
	renderSectionTable(buffer, "网络", rows, "网卡", "接收速率", "发送速率", "接收包/秒", "发送包/秒", "接收丢包率", "发送丢包率", "采集状态")
}

func workerResourceDevices(raw any, idKey string, metrics ...map[string]any) map[string]any {
	devices := make(map[string]any)
	items, _ := raw.([]any)
	for _, item := range items {
		object := workerObject(item)
		if id, ok := object[idKey].(string); ok && id != "" {
			devices[id] = object
		}
	}
	for _, values := range metrics {
		for id := range values {
			if _, found := devices[id]; !found {
				devices[id] = nil
			}
		}
	}
	return devices
}

func workerFilesystemTable(buffer *bytes.Buffer, snapshot map[string]any) {
	items, _ := snapshot["filesystems"].([]any)
	var rows []any
	for _, item := range items {
		filesystem := workerObject(item)
		used := "-"
		total, totalErr := strconv.ParseUint(cell(filesystem["total_bytes"]), 10, 64)
		available, availableErr := strconv.ParseUint(cell(filesystem["available_bytes"]), 10, 64)
		if totalErr == nil && availableErr == nil && total > 0 && available <= total {
			used = formatMetricNumber(float64(total-available)/float64(total), 100, "%")
		}
		readOnly := "否"
		if filesystem["read_only"] == true {
			readOnly = "是"
		}
		rows = append(rows, map[string]any{
			"路径": filesystem["path"], "类型": filesystem["filesystem_type"], "总容量": workerCell("total_bytes", filesystem["total_bytes"]),
			"可用容量": workerCell("available_bytes", filesystem["available_bytes"]), "使用率": used, "只读": readOnly, "采集状态": workerCollectionState(filesystem["status"]),
		})
	}
	slices.SortStableFunc(rows, func(left, right any) int {
		return bytes.Compare([]byte(cell(workerObject(left)["路径"])), []byte(cell(workerObject(right)["路径"])))
	})
	renderSectionTable(buffer, "文件系统", rows, "路径", "类型", "总容量", "可用容量", "使用率", "只读", "采集状态")
}

func workerCollectionState(value any) string {
	status := workerObject(value)
	return workerCell("state", status["state"])
}

func workerSnapshotErrors(snapshot map[string]any) []any {
	errors, _ := snapshot["collection_errors"].([]any)
	errors = slices.Clone(errors)
	var visit func(any, string)
	visit = func(value any, path string) {
		switch current := value.(type) {
		case map[string]any:
			if workerCell("state", current["state"]) == "不可用" {
				errors = append(errors, map[string]any{"scope_id": path, "code": current["error_code"], "message": current["error_message"]})
				return
			}
			for _, field := range sortedTaskDetailFields(current) {
				visit(field.value, path+"/"+workerLabel(field.key))
			}
		case []any:
			for _, item := range current {
				itemPath := path
				object := workerObject(item)
				for _, key := range []string{"scope_id", "device_id", "interface_id", "path"} {
					if identity, ok := object[key].(string); ok && identity != "" {
						itemPath += "/" + identity
						break
					}
				}
				visit(item, itemPath)
			}
		}
	}
	visit(snapshot, "快照")
	return errors
}
