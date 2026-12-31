package dmctl

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestTaskGetDisplaysFullConfiguration(testContext *testing.T) {
	name := strings.Repeat("中文完整名称é", 15)
	path := strings.Repeat("中文目录/", 20) + "精确文件.parquet"
	response := `{"id":"task-1","name":"` + name + `","task_type":"sync","owner":"iam:123","owner_display_name":"xxxx","status":"failed","source_fs":"src:` + path + `","destination_fs":"dst:` + path + `","source_remote":{"name":"源端存储","type":"s3","region":"aliyun"},"filter_type":"file_list","filter_paths":["` + path + `"],"filter_paths_count":1,"bw_limit":"10M","transfers":4,"checkers":8,"multi_thread_streams":2,"conflict_policy":"checksum","dry_run":false,"links":true,"pinned_workers":["worker-a","worker-b"],"priority":10,"max_shards_per_worker":2,"files_per_shard":500000,"schedule":"0 2 * * *","min_age_days":7,"is_public":false,"read_only":false,"created_at":"2026-11-01T00:00:00Z","latest_run":{"status":"failed","started_at":"2026-11-02T01:00:00Z","finished_at":"2026-11-02T02:00:00Z","duration_ms":3600000},"progress_pct":37,"shards_failed":1,"bytes_done":9007199254740993,"last_error":"read failed","error_worker_id":"worker-a","error_detail":{"technical_message":"诊断信息","sample_paths":["` + path + `"]},"extra_diagnostic":{"records":[{"custom_field":"完整诊断值"}]},"share_token":"hidden-share"}`
	output := tableCommandOutput(testContext, []string{"task", "detail", "--task-id", "task-1"}, "/api/tasks/task-1", response)
	detail := tableCommandOutput(testContext, []string{"tasks", "detail", "--task-id", "task-1"}, "/api/tasks/task-1", response)
	if detail != output {
		testContext.Fatalf("singular and plural resource names differ: %s vs %s", detail, output)
	}
	for _, want := range []string{
		"基本信息", "数据与范围", "传输配置", "调度配置", "进度与统计", "时间与最新执行", "错误信息", "其他信息",
		name, "src:" + path, "dst:" + path, "- " + path, "xxxx", "文件清单", "源端存储", "aliyun",
		"分片带宽上限", "10M", "分片文件传输并发", "分片检查并发", "单文件并行流数", "同名文件处理策略", "checksum",
		"模拟执行", "否", "保留符号链接", "是", "指定工作节点", "- worker-a", "- worker-b",
		"任务级单工作节点分片上限", "每分片文件数", "500000", "定时表达式", "0 2 * * *", "最小文件年龄 (天)",
		"37%", "9.01 PB", "开始时间", "2026-11-02 01:00:00Z", "结束时间", "2026-11-02 02:00:00Z",
		"read failed", "错误工作节点 ID", "诊断信息", "custom_field", "完整诊断值",
	} {
		if !strings.Contains(output, want) {
			testContext.Fatalf("missing %q: %s", want, output)
		}
	}
	for _, unwanted := range []string{"iam:123", "hidden-share", "路径清单未完整返回"} {
		if strings.Contains(output, unwanted) {
			testContext.Fatalf("unexpected %q: %s", unwanted, output)
		}
	}
}

func TestTaskGetWarnsAboutIncompletePathsWithoutDownloading(testContext *testing.T) {
	for _, fields := range []string{
		`"filter_type":"dir_list","filter_paths":["selected/"],"filter_paths_count":2000`,
		`"filter_type":"file_list","manifest_mode":true,"manifest_lines":2000`,
	} {
		response := `{"id":"task-1","name":"清单任务","source_fs":"src:","destination_fs":"dst:","latest_run":{"status":"success"},` + fields + `}`
		output := tableCommandOutput(testContext, []string{"task", "detail", "--task-id", "task-1"}, "/api/tasks/task-1", response)
		for _, want := range []string{"路径清单未完整返回", "请在 Web 任务详情中查看", "不能将当前详情当作完整清单"} {
			if !strings.Contains(output, want) {
				testContext.Fatalf("missing %q: %s", want, output)
			}
		}
	}
}

func TestTaskGetJSONKeepsOriginalFields(testContext *testing.T) {
	response := `{"id":"task-1","name":"完整任务","owner":"iam:123","source_fs":"src:","filter_paths":["selected/"],"transfers":4,"bytes_done":9007199254740993}`
	output, err, calls := runBusiness(testContext, []string{"task", "detail", "--task-id", "task-1"}, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || request.URL.RequestURI() != "/api/tasks/task-1" {
			testContext.Errorf("unexpected detail request: %s %s", request.Method, request.URL)
		}
		io.WriteString(writer, response)
	})
	if err != nil || calls != 1 {
		testContext.Fatalf("calls=%d err=%v output=%s", calls, err, output)
	}
	decode := func(data string) any {
		decoder := json.NewDecoder(strings.NewReader(data))
		decoder.UseNumber()
		var result any
		if err := decoder.Decode(&result); err != nil {
			testContext.Fatal(err)
		}
		return result
	}
	if !reflect.DeepEqual(decode(output), decode(response)) {
		testContext.Fatalf("structured details changed: %s", output)
	}
}

func TestTaskDetailAlignmentUsesDisplayWidth(testContext *testing.T) {
	var buffer bytes.Buffer
	fields := []taskDisplayField{{"id", "task-1"}, {"name", "中文é名称"}, {"owner_display_name", "xxxx"}}
	renderTaskDetailFields(&buffer, fields, "  ")
	lines := strings.Split(strings.TrimSuffix(buffer.String(), "\n"), "\n")
	column := -1
	index := 0
	width := displayWidth(lines[0])
	for _, line := range lines {
		if displayWidth(line) != width {
			testContext.Fatalf("unequal table widths: %s", buffer.String())
		}
		if !strings.HasPrefix(strings.TrimSpace(line), "|") {
			continue
		}
		if index >= len(fields) {
			testContext.Fatalf("unexpected table row: %s", line)
		}
		value := fields[index].value.(string)
		if !strings.HasPrefix(strings.TrimSpace(line), "| "+fieldLabel(fields[index].key)) {
			testContext.Fatalf("field label is not on the left: %s", line)
		}
		position := strings.Index(line, value)
		if position < 0 {
			testContext.Fatalf("missing value: %s", line)
		}
		width := displayWidth(line[:position])
		if column >= 0 && width != column {
			testContext.Fatalf("unaligned detail values: %s", buffer.String())
		}
		column = width
		index++
	}
	if index != len(fields) {
		testContext.Fatalf("missing table rows: %s", buffer.String())
	}
}

func TestDetailTablesKeepMultilineValuesAndSafeText(testContext *testing.T) {
	var buffer bytes.Buffer
	fields := []taskDisplayField{
		{"name", "中文é完整名称"},
		{"pinned_workers", []any{"worker-a", "worker-b"}},
		{"error_detail", map[string]any{"user_message": "copy failed\nforged", "technical_message": "\x1b[2Jdenied", "records": []any{map[string]any{"中文字段": "组合é字符", "values": []any{"first", "second"}}}}},
		{"is_public", false},
		{"empty_list", []any{}},
		{"empty_object", map[string]any{}},
		{"missing", nil},
	}
	renderTaskDetailFields(&buffer, fields, "  ")
	output := buffer.String()
	lines := strings.Split(strings.TrimSuffix(output, "\n"), "\n")
	width := displayWidth(lines[0])
	for _, line := range lines {
		if displayWidth(line) != width || !(strings.HasPrefix(line, "  +") && strings.HasSuffix(line, "+") || strings.HasPrefix(line, "  |") && strings.HasSuffix(line, "|")) {
			testContext.Fatalf("broken table boundary: %q\n%s", line, output)
		}
	}
	for _, value := range []string{"中文é完整名称", "- worker-a", "- worker-b", `copy failed\nforged`, "组合é字符", "- first", "- second", "否", "[]", "{}"} {
		if !strings.Contains(output, value) {
			testContext.Fatalf("missing %q: %s", value, output)
		}
	}
	if strings.ContainsRune(output, '\x1b') || strings.Contains(output, "copy failed\nforged") {
		testContext.Fatalf("terminal control characters were not escaped: %q", output)
	}
	for _, render := range []func(map[string]any) []byte{renderTaskDetails, renderShardDetails} {
		output := string(render(map[string]any{"id": "fixture-id", "status": "failed", "last_error": "copy failed"}))
		if !strings.Contains(output, "| ID") || !strings.Contains(output, "| 最近错误") || !strings.Contains(output, " | copy failed") {
			testContext.Fatalf("details are not rendered as a vertical table: %s", output)
		}
	}
}

func TestDetailsUseFullWidthSectionHeaders(testContext *testing.T) {
	for _, scenario := range []struct {
		name     string
		render   func(map[string]any) []byte
		sections []string
	}{
		{"task", renderTaskDetails, []string{"基本信息", "数据与范围", "进度与统计", "时间与最新执行", "清单与预检", "错误信息", "其他信息", "提示"}},
		{"shard", renderShardDetails, []string{"分片信息", "进度与时间", "错误信息", "其他信息"}},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			detail := map[string]any{"id": "fixture-id", "status": "failed", "bytes_done": 12, "last_error": "详细错误信息", "extra": "额外字段"}
			if scenario.name == "task" {
				detail["manifest_mode"] = true
				detail["error_shard_id"] = "shard-1"
			}
			output := string(scenario.render(detail))
			lines := strings.Split(strings.TrimSuffix(output, "\n"), "\n")
			width := displayWidth(lines[0])
			sections := map[string]bool{}
			for _, section := range scenario.sections {
				sections[section] = false
			}
			for _, line := range lines {
				if displayWidth(line) != width {
					testContext.Fatalf("sections do not share column widths: %s", output)
				}
				trimmed := strings.TrimSpace(line)
				if strings.HasPrefix(trimmed, "+") {
					continue
				}
				if !strings.HasPrefix(trimmed, "|") || !strings.HasSuffix(trimmed, "|") {
					testContext.Fatalf("text outside table: %q", line)
				}
				columns := strings.Split(trimmed, "|")
				label := strings.TrimSpace(columns[1])
				if _, exists := sections[label]; exists {
					if len(columns) != 3 {
						testContext.Fatalf("section must span both columns: %q", line)
					}
					sections[label] = true
				} else if len(columns) != 4 {
					testContext.Fatalf("expected two columns for a detail field: %q", line)
				}
			}
			for section, found := range sections {
				if !found {
					testContext.Fatalf("missing section %s: %s", section, output)
				}
			}
		})
	}
}

func TestDetailSectionWidthDoesNotWidenLabels(testContext *testing.T) {
	for _, fields := range [][]taskDisplayField{
		{{"中文组合é字符标题独占一行", detailSectionValue{}}, {"id", "1"}},
		{{"中文组合é字符标题独占一行", detailSectionValue{}}},
		{{"基本信息", detailSectionValue{}}, {"中文组合é字符标题独占一行", detailSectionValue{}}, {"id", "1"}},
	} {
		var buffer bytes.Buffer
		renderTaskDetailFields(&buffer, fields, "  ")
		lines := strings.Split(strings.TrimSuffix(buffer.String(), "\n"), "\n")
		width := displayWidth(lines[0])
		if strings.Count(lines[0], "+") != 2 {
			testContext.Fatalf("section top border must not divide columns: %s", buffer.String())
		}
		for _, line := range lines {
			if displayWidth(line) != width {
				testContext.Fatalf("section exceeds table width: %s", buffer.String())
			}
			if strings.HasPrefix(strings.TrimSpace(line), "| ID") && !strings.HasPrefix(strings.TrimSpace(line), "| ID |") {
				testContext.Fatalf("section title widened field labels: %s", buffer.String())
			}
		}
	}
}
