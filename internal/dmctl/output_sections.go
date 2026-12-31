package dmctl

import (
	"bytes"
	"fmt"
	"maps"
	"strings"
)

type outputSection struct {
	title string
	keys  string
}

func renderBrief(object map[string]any) []byte {
	var buffer bytes.Buffer
	fields := sortedTaskDetailFields(object)
	width := 0
	for _, field := range fields {
		width = max(width, displayWidth(fieldLabel(field.key)+":"))
	}
	for _, field := range fields {
		label := fieldLabel(field.key) + ":"
		fmt.Fprintf(&buffer, "%s%s%s\n", label, strings.Repeat(" ", width-displayWidth(label)+2), tableCell(field.key, field.value))
	}
	return buffer.Bytes()
}

func renderObjectSections(object map[string]any, sections ...outputSection) []byte {
	view := maps.Clone(object)
	var fields []taskDisplayField
	for _, section := range sections {
		var rows []taskDisplayField
		for _, key := range strings.Fields(section.keys) {
			if value, found := view[key]; found {
				rows = append(rows, taskDisplayField{key, value})
				delete(view, key)
			}
		}
		if len(rows) > 0 {
			fields = append(fields, taskDisplayField{section.title, detailSectionValue{}})
			fields = append(fields, rows...)
		}
	}
	if len(view) > 0 {
		fields = append(fields, taskDisplayField{"其他信息", detailSectionValue{}})
		fields = append(fields, sortedTaskDetailFields(view)...)
	}
	if len(fields) == 0 {
		return []byte("暂无数据\n")
	}
	var buffer bytes.Buffer
	renderTaskDetailFields(&buffer, fields, "")
	return buffer.Bytes()
}

func renderSectionTable(buffer *bytes.Buffer, title string, rows []any, columns ...string) {
	if len(rows) == 0 {
		return
	}
	if buffer.Len() > 0 {
		buffer.WriteByte('\n')
	}
	table := renderTable(rows, columns...)
	border, _, _ := strings.Cut(string(table), "\n")
	titleWidth := displayWidth(border) - 4
	if titleWidth < 1 {
		titleWidth = 1
	}
	title = truncateDisplay(title, titleWidth, "…")
	fmt.Fprintf(buffer, "+%s+\n| %s%s |\n", strings.Repeat("-", titleWidth+2), title, strings.Repeat(" ", titleWidth-displayWidth(title)))
	buffer.Write(table)
}

func renderRemoteDetails(object map[string]any) []byte {
	if remote, ok := object["remote"].(map[string]any); ok {
		object = remote
	}
	view := maps.Clone(object)
	var workers []any
	if sync, ok := view["sync"].(map[string]any); ok {
		sync = maps.Clone(sync)
		workers, _ = sync["workers"].([]any)
		delete(sync, "workers")
		view["sync"] = sync
	}
	var buffer bytes.Buffer
	buffer.Write(renderObjectSections(view,
		outputSection{"基本信息", "id name type created_at updated_at"},
		outputSection{"存储配置", "params mount_points allowed_users"},
		outputSection{"配置同步", "sync"}))
	renderSectionTable(&buffer, "工作节点配置同步", workers, "worker_id", "status", "error")
	return buffer.Bytes()
}

func renderFilesystemOutput(object map[string]any, action string) []byte {
	if action == "stat" {
		return renderObjectSections(object, outputSection{"路径信息", "exists is_dir"})
	}
	var rows []any
	for _, category := range []struct{ key, label string }{{"dirs", "目录"}, {"files", "文件"}} {
		items, _ := object[category.key].([]any)
		for _, item := range items {
			rows = append(rows, map[string]any{"entry_type": category.label, "path": item})
		}
	}
	var buffer bytes.Buffer
	if len(rows) > 0 {
		renderSectionTable(&buffer, "目录与文件", rows, "entry_type", "path")
	} else {
		buffer.WriteString("暂无数据\n")
	}
	fmt.Fprintf(&buffer, "共 %d 条\n", len(rows))
	if object["truncated"] == true {
		buffer.WriteString("结果已截断；请指定更具体的路径或使用 --search 缩小范围。\n")
	}
	return buffer.Bytes()
}

func renderShardProgress(result any, ids ...string) []byte {
	object, _ := result.(map[string]any)
	if items, ok := object["items"].(map[string]any); ok {
		var rows []any
		for _, field := range sortedTaskDetailFields(items) {
			progress, _ := field.value.(map[string]any)
			row := maps.Clone(progress)
			if row == nil {
				continue
			}
			row["shard_id"], row["files_done"] = field.key, row["transfers"]
			rows = append(rows, row)
		}
		if len(rows) == 0 {
			return []byte("暂无可见的活动分片进度；分片可能未运行、不存在或无权访问。\n")
		}
		return renderTable(rows, "shard_id", "bytes_done", "files_done", "speed")
	}
	view := maps.Clone(object)
	if view == nil {
		return []byte("暂无数据\n")
	}
	if len(ids) > 0 {
		view["shard_id"] = ids[0]
	}
	if transfers, found := view["transfers"]; found {
		view["files_done"] = transfers
		delete(view, "transfers")
	}
	return renderObjectSections(view, outputSection{"分片进度", "shard_id bytes_done bytes_total files_done total_transfers speed checks errors eta"})
}

func renderActionResult(result any, resource, action string) []byte {
	messages := map[string]string{
		"tasks/create": "任务已创建", "tasks/stop": "已提交任务停止请求", "tasks/rerun": "已提交任务重跑请求",
		"tasks/delete": "已提交任务删除请求", "tasks/visibility": "任务可见性已更新", "tasks/share": "已生成任务分享链接（登录后只读访问）",
		"shard/retry": "已提交分片重试请求", "regions/create": "区域已创建", "regions/update": "区域已更新", "regions/delete": "区域已删除",
		"remotes/create": "远端存储配置已保存", "remotes/update": "远端存储配置已更新", "remotes/delete": "远端存储已删除",
		"remotes/confirm": "远端存储配置校验通过（尚未保存）",
		"log-level/set":   "Server 日志级别已更新",
	}
	message := messages[resource+"/"+action]
	if message == "" {
		message = "操作成功"
	}
	var buffer bytes.Buffer
	fmt.Fprintf(&buffer, "✓ %s\n", message)
	object, _ := result.(map[string]any)
	if len(object) == 1 && object["acknowledged"] == true {
		return buffer.Bytes()
	}
	if len(object) > 0 {
		switch {
		case resource == "remotes" && action != "confirm":
			buffer.Write(renderRemoteDetails(object))
		case resource == "tasks" && object["id"] != nil:
			buffer.Write(renderTaskDetails(object))
		case resource == "shard":
			buffer.Write(renderShardDetails(object))
		default:
			fields := append([]taskDisplayField{{"操作结果", detailSectionValue{}}}, sortedTaskDetailFields(object)...)
			renderTaskDetailFields(&buffer, fields, "")
		}
	}
	return buffer.Bytes()
}
