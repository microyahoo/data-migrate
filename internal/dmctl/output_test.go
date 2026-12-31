package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
)

func TestTaskListHumanOutput(testContext *testing.T) {
	name := strings.Repeat("长城ADC30L迁移任务2026-05(1)", 4)
	response := `{"facets":{"owners":[{"value":"iam:123","label":"hidden-owner"}]},"page":1,"size":10,"total":2314,"items":[{"id":"task-1","name":"` + name + `","owner_display_name":"hairuiyang","task_type":"sync","status":"running","source_fs":"very-long-source:path","destination_fs":"very-long-destination:path","filter_type":"dir_list","filter_paths_count":2,"progress_pct":37,"shards_done":2,"shards_total":20,"created_at":"2026-11-01T08:00:00Z","latest_run":{"started_at":"2026-11-02T09:00:00Z","finished_at":null}},{"id":"task-2","name":"é测试","task_type":"insight","source_fs":"insight-source:path","destination_fs":"must-not-show-destination","status":"completed","progress_pct":100,"latest_run":{"started_at":"2026-11-02T10:00:00Z","finished_at":"2026-11-02T11:00:00Z"}} ]}`
	for _, format := range []string{"table", "json", "yaml"} {
		testContext.Run(format, func(testContext *testing.T) {
			output := tableCommandOutput(testContext, []string{"tasks", "list", "-o=" + format}, "/api/tasks", response)
			if format != "table" {
				var value map[string]any
				var err error
				if format == "json" {
					err = json.Unmarshal([]byte(output), &value)
				} else {
					err = yaml.Unmarshal([]byte(output), &value)
				}
				if err != nil || value["facets"] == nil || !strings.Contains(output, "very-long-source:path") || !strings.Contains(output, "hidden-owner") {
					testContext.Fatalf("structured output lost fields: %v %s", err, output)
				}
				return
			}
			for _, want := range []string{"任务 ID", "任务名", "创建人", "hairuiyang", "任务类型", "状态", "进度", "task-1", "运行中", "37%", "已完成", "第 1 页 · 每页 10 条 · 共 2314 条"} {
				if !strings.Contains(output, want) {
					testContext.Fatalf("missing %q: %s", want, output)
				}
			}
			for _, unwanted := range []string{"源路径", "目标路径", "传输范围", "数据源", "创建时间", "开始时间", "结束时间", "完成分片", "总分片", "very-long-source:path", "facets", "hidden-owner", "iam:123", "source_fs", "must-not-show-destination", "null", "\t"} {
				if strings.Contains(output, unwanted) {
					testContext.Fatalf("unexpected %q: %s", unwanted, output)
				}
			}
			assertTableAlignment(testContext, output)
			header := strings.Split(strings.Split(output, "\n")[1], "|")[1:7]
			for index, want := range []string{"任务 ID", "任务名", "任务类型", "状态", "创建人", "进度"} {
				if strings.TrimSpace(header[index]) != want {
					testContext.Fatalf("unexpected column order: %v", header)
				}
			}
			var fullName strings.Builder
			for _, line := range strings.Split(output, "\n") {
				if !strings.HasPrefix(line, "|") {
					continue
				}
				cells := strings.Split(line, "|")
				if len(cells) != 8 {
					testContext.Fatalf("expected six columns: %s", line)
				}
				if strings.TrimSpace(cells[1]) == "task-2" {
					break
				}
				if strings.TrimSpace(cells[2]) != "任务名" {
					fullName.WriteString(strings.TrimSpace(cells[2]))
				}
			}
			if fullName.String() != name || strings.Contains(output, name) {
				testContext.Fatalf("name was truncated or not wrapped: %s", output)
			}
		})
	}
}

func TestTaskNameColumnIsWiderAndWraps(testContext *testing.T) {
	for _, scenario := range []struct {
		name  string
		width int
	}{
		{strings.Repeat("中", 24), 48},
		{strings.Repeat("中", 40), 80},
		{strings.Repeat("中", 50), 84},
		{strings.Repeat("a", 80), 80},
		{strings.Repeat("a", 85), 85},
		{strings.Repeat("a", 86), 85},
		{strings.Repeat("a", 120), 85},
	} {
		name := scenario.name
		output := string(renderTaskPage(map[string]any{"items": []any{map[string]any{"id": "task-1", "name": name}}}))
		assertTableAlignment(testContext, output)
		var restored strings.Builder
		maximum := 0
		for _, line := range strings.Split(output, "\n") {
			if !strings.HasPrefix(line, "|") {
				continue
			}
			cells := strings.Split(line, "|")
			value := strings.TrimSpace(cells[2])
			if value == "任务名" {
				continue
			}
			maximum = max(maximum, displayWidth(value))
			restored.WriteString(value)
		}
		if restored.String() != name || maximum != scenario.width {
			testContext.Fatalf("wrong task-name width or lost text: %s", output)
		}
	}
}

func TestResourceListHumanColumns(testContext *testing.T) {
	for _, scenario := range []struct {
		name, path, response string
		want                 []string
	}{
		{"workers", "/api/workers", `[{"id":"worker-1","ip_address":"2001:db8::1234","region":"深圳","connection_state":"connected","scheduling_state":"enabled","health_state":"healthy","active_shards":3,"max_shards":27,"effective_max_shards":27,"agent_version":"v0.5.1","rclone_version":"v1.70.3"},{"id":"worker-2","region":"aliyun","connection_state":"disconnected","scheduling_state":"disabled","health_state":"unknown","active_shards":0,"max_shards":0,"effective_max_shards":13}]`, []string{"IP", "2001:db8::1234", "深圳", "已连接", "已断开", "启用", "禁用", "活跃分片", "分片上限", "27", "13", "Agent 版本", "v0.5.1", "rclone 版本", "v1.70.3"}},
		{"regions", "/api/regions", `[{"id":"region-1","code":"aliyun","name":"阿里云","built_in":true}]`, []string{"编码", "名称", "内置", "阿里云", "是"}},
		{"remotes", "/api/remotes", `{"items":[{"id":"remote-1","name":"深圳存储","type":"s3","params":{"dm_region":"idc"},"updated_at":"2026-11-06T09:00:00Z"}],"page":1,"size":10,"total":1}`, []string{"类型", "区域", "深圳存储", "s3", "idc", "更新时间"}},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			output := tableCommandOutput(testContext, []string{scenario.name, "list"}, scenario.path, scenario.response)
			for _, want := range scenario.want {
				if !strings.Contains(output, want) {
					testContext.Fatalf("missing %q: %s", want, output)
				}
			}
			assertTableAlignment(testContext, output)
		})
	}
}

func TestWorkerListShardLimit(testContext *testing.T) {
	for _, scenario := range []struct {
		name, fields, want string
	}{
		{"default", `"max_shards":0,"effective_max_shards":8`, "8"},
		{"configured_global", `"max_shards":0,"effective_max_shards":13`, "13"},
		{"worker_override", `"max_shards":27,"effective_max_shards":27`, "27"},
		{"uncapped", `"max_shards":0,"effective_max_shards":0`, "无上限"},
		{"legacy_override", `"max_shards":27`, "27"},
		{"legacy_inherited", `"max_shards":0`, "未知"},
		{"legacy_negative", `"max_shards":-1`, "未知"},
		{"missing_limit", `"active_shards":0`, "未知"},
		{"null_inherited", `"max_shards":0,"effective_max_shards":null`, "未知"},
		{"null_effective", `"max_shards":27,"effective_max_shards":null`, "27"},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			response := `[{"id":"worker-1",` + scenario.fields + `}]`
			output := tableCommandOutput(testContext, []string{"worker", "list"}, "/api/workers", response)
			for _, line := range strings.Split(output, "\n") {
				if !strings.HasPrefix(line, "|") || !strings.Contains(line, "worker-1") {
					continue
				}
				columns := strings.Split(line, "|")
				if len(columns) != 13 || strings.TrimSpace(columns[9]) != scenario.want || strings.TrimSpace(columns[11]) != "-" {
					testContext.Fatalf("unexpected Worker capacity or missing rclone version: %s", output)
				}
				assertTableAlignment(testContext, output)
				return
			}
			testContext.Fatalf("missing Worker row: %s", output)
		})
	}
}

func TestWorkerListStructuredOutput(testContext *testing.T) {
	response := `[{"id":"worker-1","max_shards":0,"effective_max_shards":13,"rclone_version":"v1.70.3"},{"id":"worker-2","max_shards":0,"effective_max_shards":0}]`
	for _, format := range []string{"json", "yaml"} {
		testContext.Run(format, func(testContext *testing.T) {
			output := tableCommandOutput(testContext, []string{"workers", "list", "-o=" + format}, "/api/workers", response)
			var workers []map[string]any
			var err error
			if format == "json" {
				err = json.Unmarshal([]byte(output), &workers)
			} else {
				err = yaml.Unmarshal([]byte(output), &workers)
			}
			if err != nil || len(workers) != 2 {
				testContext.Fatalf("invalid structured output: %v %s", err, output)
			}
			if cell(workers[0]["max_shards"]) != "0" || cell(workers[0]["effective_max_shards"]) != "13" || workers[0]["rclone_version"] != "v1.70.3" {
				testContext.Fatalf("structured output lost Worker configuration: %s", output)
			}
			if cell(workers[1]["max_shards"]) != "0" || cell(workers[1]["effective_max_shards"]) != "0" {
				testContext.Fatalf("structured output lost uncapped Worker capacity: %s", output)
			}
		})
	}
}

func TestTableDisplayWidthAndTruncation(testContext *testing.T) {
	name := strings.Repeat("中文名称", 20)
	output := string(renderTable([]any{
		map[string]any{"id": "task-1", "name": name},
		map[string]any{"id": "task-2", "name": "é📦测试"},
	}, "id", "name"))
	if !utf8.ValidString(output) || strings.Contains(output, name) || !strings.Contains(output, "...") || !strings.Contains(output, "é📦测试") {
		testContext.Fatalf("invalid truncation: %q", output)
	}
	assertTableAlignment(testContext, output)
	if displayWidth(strings.Split(strings.Split(output, "\n")[3], "|")[2])-2 > 32 {
		testContext.Fatalf("name column exceeds display budget: %s", output)
	}
	var details bytes.Buffer
	renderDetails(&details, map[string]any{"username": "value-one", "环境": "value-two", "abc": "value-three"}, "")
	wantColumn := -1
	for _, line := range strings.Split(strings.TrimSuffix(details.String(), "\n"), "\n") {
		if !strings.Contains(line, "value-") {
			continue
		}
		column := displayWidth(line[:strings.Index(line, "value-")])
		if wantColumn >= 0 && column != wantColumn {
			testContext.Fatalf("misaligned detail values: %s", details.String())
		}
		wantColumn = column
	}
}

func TestDisplayWidthUsesCJKLanguageFallback(testContext *testing.T) {
	condition := newDisplayWidthCondition(func(key string) string {
		if key == "LANG" {
			return "zh_CN.UTF-8"
		}
		return "C.UTF-8"
	})
	if !condition.EastAsianWidth || condition.StringWidth("·") != 2 {
		testContext.Fatalf("CJK locale did not enable ambiguous-width handling")
	}
	if isCJKLocale("en_US.UTF-8") || !isCJKLocale("zh_CN:en_US:en") {
		testContext.Fatalf("unexpected locale detection result")
	}
}

func TestListMetadataRetainsLogState(testContext *testing.T) {
	output := string(renderTable(map[string]any{
		"items": []any{}, "attempt_id": "attempt-1", "state": "archived", "expired": true,
		"next_cursor": "opaque-cursor", "has_more": false, "truncated": true,
	}))
	for _, want := range []string{"attempt-1", "archived", "已过期", "opaque-cursor", "还有更多", "已截断"} {
		if !strings.Contains(output, want) {
			testContext.Fatalf("lost log context %q: %s", want, output)
		}
	}
}

func tableCommandOutput(testContext *testing.T, args []string, path, response string) string {
	testContext.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || request.URL.Path != path || request.Header.Get("Authorization") != "Bearer fixture-token" {
			testContext.Errorf("unexpected request: %s %s", request.Method, request.URL)
		}
		io.WriteString(writer, response)
	}))
	defer server.Close()
	var output bytes.Buffer
	app := application{store: remoteTestStore(testContext), http: environmentHTTP(testContext, server), out: &output}
	command := app.root()
	command.SetArgs(append(args, "--token=fixture-token"))
	if err := command.ExecuteContext(context.Background()); err != nil {
		testContext.Fatal(err)
	}
	return output.String()
}

func assertTableAlignment(testContext *testing.T, output string) {
	testContext.Helper()
	wantWidth := -1
	var wantSeparators []int
	for _, line := range strings.Split(output, "\n") {
		if !strings.HasPrefix(line, "|") && !strings.HasPrefix(line, "+") {
			continue
		}
		width := displayWidth(line)
		if wantWidth >= 0 && width != wantWidth {
			testContext.Fatalf("unequal display widths %d and %d: %s", wantWidth, width, output)
		}
		wantWidth = width
		if !strings.HasPrefix(line, "|") {
			continue
		}
		var separators []int
		for index, character := range line {
			if character == '|' {
				separators = append(separators, displayWidth(line[:index]))
			}
		}
		if wantSeparators == nil {
			wantSeparators = separators
			continue
		}
		for index, column := range separators {
			if index >= len(wantSeparators) || column != wantSeparators[index] {
				testContext.Fatalf("misaligned table columns: %s", output)
			}
		}
	}
	if wantWidth < 0 {
		testContext.Fatalf("no table rendered: %s", output)
	}
}
