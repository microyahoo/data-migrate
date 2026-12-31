package dmctl

import (
	"bytes"
	"strings"
)

func renderShardPage(result any) []byte {
	page, ok := result.(map[string]any)
	if !ok {
		return renderTable(result)
	}
	workers := map[string]map[string]any{}
	options, _ := page["workers"].([]any)
	for _, option := range options {
		worker, ok := option.(map[string]any)
		if !ok {
			continue
		}
		if id, ok := worker["id"].(string); ok && id != "" {
			workers[id] = worker
		}
	}
	view := make(map[string]any, len(page))
	for key, value := range page {
		if key != "workers" && key != "has_live" {
			view[key] = value
		}
	}
	items, _ := page["items"].([]any)
	rows := make([]any, 0, len(items))
	for _, item := range items {
		shard, ok := item.(map[string]any)
		if !ok {
			rows = append(rows, item)
			continue
		}
		row := make(map[string]any, len(shard)+2)
		for key, value := range shard {
			row[key] = value
		}
		workerID, _ := shard["worker_id"].(string)
		if worker, found := workers[workerID]; found {
			row["ip_address"] = worker["ip_address"]
			row["region"] = worker["region"]
		}
		rows = append(rows, row)
	}
	view["items"] = rows
	return renderTable(view, "id", "status", "worker_id", "ip_address", "region", "attempt_id", "full_path", "bytes_done")
}

func renderShardDetails(shard map[string]any) []byte {
	details := make(map[string]any, len(shard))
	for key, value := range shard {
		details[key] = value
	}
	var buffer bytes.Buffer
	var rows []taskDisplayField
	for _, section := range []struct{ title, keys string }{
		{"分片信息", "id task_id status worker_id attempt_id retries path_prefix full_path dest_full_path manifest_path"},
		{"进度与时间", "bytes_done files_done total_bytes total_files avg_speed created_at updated_at finished_at"},
		{"错误信息", "last_error error_detail"},
	} {
		var fields []taskDisplayField
		for _, key := range strings.Fields(section.keys) {
			if value, exists := details[key]; exists {
				fields = append(fields, taskDisplayField{key, value})
				delete(details, key)
			}
		}
		if len(fields) == 0 {
			continue
		}
		rows = append(rows, taskDisplayField{section.title, detailSectionValue{}})
		rows = append(rows, fields...)
	}
	if len(details) > 0 {
		rows = append(rows, taskDisplayField{"其他信息", detailSectionValue{}})
		rows = append(rows, sortedTaskDetailFields(details)...)
	}
	renderTaskDetailFields(&buffer, rows, "")
	return buffer.Bytes()
}
