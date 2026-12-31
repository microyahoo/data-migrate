package dmctl

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
)

type taskDisplayField struct {
	key   string
	value any
}

type detailSectionValue struct{}

type detailTextLines []string

func (app *application) listTaskPage(cmd *cobra.Command, query url.Values) error {
	selected, err := app.selectAuthorization(cmd.Context())
	if err != nil {
		return err
	}
	page, err := selected.taskPage(cmd.Context(), query)
	if err != nil {
		return err
	}
	owners, err := resolveTaskOwners(query["owner"], page)
	if err != nil {
		return err
	}
	if app.errOut != nil && (app.format == "" || app.format == "table") {
		if missing := unmatchedOwnerNames(query["owner"], page); len(missing) > 0 {
			fmt.Fprintf(app.errOut, "提示：未找到创建人 %s 的可见任务；--owner 按姓名或用户名精确匹配，请检查拼写\n", strings.Join(missing, "、"))
		}
	}
	if !slices.Equal(owners, query["owner"]) {
		query["owner"] = owners
		page, err = selected.taskPage(cmd.Context(), query)
		if err != nil {
			return err
		}
	}
	items, _ := page["items"].([]any)
	for _, item := range items {
		task, ok := item.(map[string]any)
		id, _ := task["id"].(string)
		if !ok || checkID(id) != nil {
			return failure(6, "invalid_task_response")
		}
	}
	return app.emit(redact(page, false), "task_summary")
}

func (selected *authorization) taskPage(ctx context.Context, query url.Values) (map[string]any, error) {
	result, err := selected.request(ctx, http.MethodGet, withQuery("/api/tasks", query), nil)
	if err != nil {
		return nil, err
	}
	page, ok := result.(map[string]any)
	items, isList := page["items"].([]any)
	limit, _ := strconv.Atoi(query.Get("size"))
	if !ok || !isList && page["items"] != nil || len(items) > limit {
		return nil, failure(6, "invalid_page_response")
	}
	if _, present := page["items"]; !present {
		return nil, failure(6, "invalid_page_response")
	}
	return page, nil
}

func (app *application) completeTaskTimes(ctx context.Context, selected *authorization, cmd *cobra.Command, task map[string]any) error {
	withTimes, _ := cmd.Flags().GetBool("with-times")
	if !withTimes || app.format != "" && app.format != "table" || task["latest_run"] != nil {
		return nil
	}
	if (task["status"] == "pending" || task["status"] == "importing") && task["last_run_at"] == nil {
		return nil
	}
	id, _ := task["id"].(string)
	query := url.Values{"page": {"1"}, "size": {"1"}}
	shareQuery(cmd, query)
	var runs any
	err := selected.authorized(ctx, true, func(client api, token string) error {
		var err error
		runs, err = client.request(ctx, http.MethodGet, withQuery("/api/tasks/"+id+"/runs", query), token, nil, false)
		if code(err) == 4 {
			return nil
		}
		return err
	})
	if err != nil {
		return err
	}
	if runs == nil {
		return nil
	}
	object, ok := runs.(map[string]any)
	records, isList := object["items"].([]any)
	if !ok || !isList && object["items"] != nil || len(records) > 1 {
		return failure(6, "invalid_page_response")
	}
	if _, present := object["items"]; !present {
		return failure(6, "invalid_page_response")
	}
	if len(records) == 1 {
		run, ok := records[0].(map[string]any)
		if !ok || run["task_id"] != nil && run["task_id"] != id {
			return failure(6, "invalid_task_response")
		}
		task["latest_run"] = run
	}
	return nil
}

func taskExecutionTimes(task map[string]any) (any, any) {
	run, _ := task["latest_run"].(map[string]any)
	return run["started_at"], run["finished_at"]
}

const taskListNameMaxWidth = 85

func renderTaskPage(result any) []byte {
	page, _ := result.(map[string]any)
	items, _ := page["items"].([]any)
	var buffer bytes.Buffer
	columns := []string{"id", "name", "task_type", "status", "owner_display_name", "progress_pct"}
	rows := [][]string{{"任务 ID", "任务名", "任务类型", "状态", "创建人", "进度"}}
	widths := make([]int, len(columns))
	for _, item := range items {
		task, _ := item.(map[string]any)
		kind := task["task_type"]
		if kind == nil || kind == "" {
			kind = "sync"
		}
		values := []any{task["id"], task["name"], kind, task["status"], taskOwnerName(task, page["facets"]), task["progress_pct"]}
		row := make([]string, len(columns))
		for index, column := range columns {
			width := columnWidth(column)
			if column == "name" {
				width = taskListNameMaxWidth
			}
			row[index] = displayWidthCondition.Wrap(tableCell(column, values[index]), width)
		}
		rows = append(rows, row)
	}
	for _, row := range rows {
		for index, value := range row {
			for _, line := range strings.Split(value, "\n") {
				widths[index] = max(widths[index], displayWidth(line))
			}
		}
	}
	if len(items) == 0 {
		buffer.WriteString("暂无任务\n")
	} else {
		border := "+"
		for _, width := range widths {
			border += strings.Repeat("-", width+2) + "+"
		}
		fmt.Fprintln(&buffer, border)
		for _, row := range rows {
			lines := make([][]string, len(columns))
			height := 1
			for index, value := range row {
				lines[index] = strings.Split(value, "\n")
				height = max(height, len(lines[index]))
			}
			for lineIndex := 0; lineIndex < height; lineIndex++ {
				for index, parts := range lines {
					value := ""
					if lineIndex < len(parts) {
						value = parts[lineIndex]
					}
					fmt.Fprintf(&buffer, "| %s%s ", value, strings.Repeat(" ", widths[index]-displayWidth(value)))
				}
				buffer.WriteString("|\n")
			}
			fmt.Fprintln(&buffer, border)
		}
	}
	renderPageFooter(&buffer, page)
	return buffer.Bytes()
}

func taskDisplayDetails(task map[string]any) map[string]any {
	details := make(map[string]any, len(task)+3)
	for key, value := range task {
		details[key] = value
	}
	details["owner_display_name"] = taskOwnerName(task, nil)
	delete(details, "owner")
	if task["task_type"] == "insight" {
		details["data_source"] = task["source_fs"]
		delete(details, "source_fs")
		delete(details, "destination_fs")
		delete(details, "destination_remote")
	} else {
		details["transfer_scope"] = taskTransferScope(task)
	}
	details["started_at"], details["finished_at"] = taskExecutionTimes(task)
	return details
}

func renderTaskDetails(task map[string]any) []byte {
	details := taskDisplayDetails(task)
	shardErrorID, _ := details["error_shard_id"].(string)
	if shardErrorID != "" {
		for _, key := range []string{"error_detail", "error_occurred_at", "error_worker_id", "error_shard_id", "error_attempt_id"} {
			delete(details, key)
		}
	}
	if details["task_type"] == nil || details["task_type"] == "" {
		details["task_type"] = "sync"
	}
	var buffer bytes.Buffer
	var rows []taskDisplayField
	for _, section := range []struct{ title, keys string }{
		{"基本信息", "id name task_type status owner_display_name is_public read_only feishu_notify"},
		{"数据与范围", "data_source source_fs source_remote destination_fs destination_remote transfer_scope filter_type filter_paths_count filter_paths list_first_type"},
		{"传输配置", "bw_limit transfers checkers multi_thread_streams conflict_policy dry_run links list_first_copy diff_precheck pinned_workers"},
		{"调度配置", "priority max_shards_per_worker dirs_per_shard files_per_shard schedule min_age_days min_age_date scheduled_start_at next_run_at"},
		{"进度与统计", "progress_pct has_live shards_total shards_done shards_running shards_failed total_files bytes_done files_done avg_speed shard_bytes_done shard_files_done transferred_bytes transferred_files finished_runs insight_runs run_count"},
		{"时间与最新执行", "created_at updated_at started_at finished_at last_run_at latest_run"},
		{"清单与预检", "manifest_mode manifest_state manifest_source manifest_file_name manifest_lines manifest_shards manifest_produced_shards manifest_version manifest_storage_fs manifest_commit_marker manifest_producer_worker_id diff_precheck_task_id diff_precheck_missing_path diff_precheck_missing_lines"},
		{"错误信息", "last_error error_detail error_occurred_at error_worker_id error_shard_id error_attempt_id"},
	} {
		var fields []taskDisplayField
		for _, key := range strings.Fields(section.keys) {
			if value, present := details[key]; present {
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
	paths, _ := task["filter_paths"].([]any)
	var hints []taskDisplayField
	if shardErrorID != "" {
		hints = append(hints, taskDisplayField{"错误下钻", "分片错误请查看：task shard detail --shard-id " + shardErrorID})
	}
	count, _ := strconv.Atoi(cell(task["filter_paths_count"]))
	if count > len(paths) || task["manifest_mode"] == true && len(paths) == 0 {
		hints = append(hints, taskDisplayField{"路径清单提示", "路径清单未完整返回；请在 Web 任务详情中查看，不能将当前详情当作完整清单。"})
	}
	if len(hints) > 0 {
		rows = append(rows, taskDisplayField{"提示", detailSectionValue{}})
		rows = append(rows, hints...)
	}
	renderTaskDetailFields(&buffer, rows, "")
	return buffer.Bytes()
}

func sortedTaskDetailFields(object map[string]any) []taskDisplayField {
	keys := make([]string, 0, len(object))
	for key := range object {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	fields := make([]taskDisplayField, 0, len(keys))
	for _, key := range keys {
		fields = append(fields, taskDisplayField{key, object[key]})
	}
	return fields
}

func renderTaskDetailFields(buffer *bytes.Buffer, fields []taskDisplayField, indent string) {
	if len(fields) == 0 {
		return
	}
	type detailRow struct {
		label   string
		lines   []string
		section bool
	}
	rows := make([]detailRow, 0, len(fields))
	labelWidth, valueWidth, sectionWidth := 0, 0, 0
	for _, field := range fields {
		label := cell(fieldLabel(field.key))
		if _, section := field.value.(detailSectionValue); section {
			sectionWidth = max(sectionWidth, displayWidth(label))
			rows = append(rows, detailRow{label: label, section: true})
			continue
		}
		lines := detailValueLines(field.key, field.value)
		labelWidth = max(labelWidth, displayWidth(label))
		for _, line := range lines {
			valueWidth = max(valueWidth, displayWidth(line))
		}
		rows = append(rows, detailRow{label: label, lines: lines})
	}
	valueWidth = max(valueWidth, sectionWidth-labelWidth-3)
	sectionWidth = labelWidth + valueWidth + 3
	border := indent + "+" + strings.Repeat("-", labelWidth+2) + "+" + strings.Repeat("-", valueWidth+2) + "+\n"
	sectionBorder := indent + "+" + strings.Repeat("-", sectionWidth+2) + "+\n"
	if rows[0].section {
		buffer.WriteString(sectionBorder)
	} else {
		buffer.WriteString(border)
	}
	for rowIndex, row := range rows {
		if row.section {
			fmt.Fprintf(buffer, "%s| %s%s |\n", indent, row.label, strings.Repeat(" ", sectionWidth-displayWidth(row.label)))
		} else {
			for index, line := range row.lines {
				label := ""
				if index == 0 {
					label = row.label
				}
				fmt.Fprintf(buffer, "%s| %s%s | %s%s |\n", indent, label, strings.Repeat(" ", labelWidth-displayWidth(label)), line, strings.Repeat(" ", valueWidth-displayWidth(line)))
			}
		}
		if row.section && (rowIndex+1 == len(rows) || rows[rowIndex+1].section) {
			buffer.WriteString(sectionBorder)
		} else {
			buffer.WriteString(border)
		}
	}
}

func detailValueLines(key string, value any) []string {
	switch value := value.(type) {
	case detailTextLines:
		return value
	case map[string]any:
		if len(value) == 0 {
			return []string{"{}"}
		}
		var lines []string
		for _, field := range sortedTaskDetailFields(value) {
			parts := detailValueLines(field.key, field.value)
			lines = append(lines, cell(fieldLabel(field.key))+": "+parts[0])
			for _, part := range parts[1:] {
				lines = append(lines, "  "+part)
			}
		}
		return lines
	case []any:
		if len(value) == 0 {
			return []string{"[]"}
		}
		var lines []string
		for _, item := range value {
			parts := detailValueLines(key, item)
			lines = append(lines, "- "+parts[0])
			for _, part := range parts[1:] {
				lines = append(lines, "  "+part)
			}
		}
		return lines
	case bool:
		if value {
			return []string{"是"}
		}
		return []string{"否"}
	default:
		return []string{tableCell(key, value)}
	}
}

func taskTransferScope(task map[string]any) string {
	kind, _ := task["filter_type"].(string)
	if task["list_first_copy"] == true || task["diff_precheck"] == true {
		if original, ok := task["list_first_type"].(string); ok && original != "" {
			kind = original
		}
	}
	labels := map[string]string{"": "全部数据", "all": "全部数据", "file_list": "文件清单", "dir_list": "目录清单（递归）"}
	label, ok := labels[kind]
	if !ok {
		label = kind
	}
	if count := task["filter_paths_count"]; count != nil && kind != "all" && kind != "" {
		label += "（" + cell(count) + " 条）"
	}
	if task["manifest_mode"] == true && task["list_first_copy"] != true && task["diff_precheck"] != true {
		label += " · 上传清单"
	}
	return label
}
