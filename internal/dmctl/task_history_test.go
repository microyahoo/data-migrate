package dmctl

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestRenderTaskErrorPage(testContext *testing.T) {
	page := map[string]any{
		"items": []any{
			map[string]any{
				"occurred_at":    "2026-11-01T08:00:00Z",
				"shard_id":       "shard_1",
				"attempt_id":     "attempt_1",
				"stage":          "transferring",
				"status":         "failed",
				"event_id":       "event_1",
				"worker_id":      "worker_1",
				"attempt_number": float64(2),
				"error":          map[string]any{"user_message": "磁盘已满", "technical_message": "no space left on device", "code": "ENOSPC"},
			},
		},
		"total": float64(1), "page": float64(1), "size": float64(10),
	}
	output := string(renderTaskErrorPage(page))
	for _, want := range []string{"磁盘已满", "shard_1", "attempt_1", "失败", "第 1 页 · 每页 10 条 · 共 1 条"} {
		if !strings.Contains(output, want) {
			testContext.Fatalf("output misses %q:\n%s", want, output)
		}
	}
	if strings.Contains(output, "no space left on device") {
		testContext.Fatalf("technical message leaked into the table:\n%s", output)
	}
}

func TestRenderTaskErrorPageFallsBackToTechnicalMessage(testContext *testing.T) {
	page := map[string]any{"items": []any{
		map[string]any{"shard_id": "shard_1", "error": map[string]any{"technical_message": "connection reset"}},
	}}
	if output := string(renderTaskErrorPage(page)); !strings.Contains(output, "connection reset") {
		testContext.Fatalf("fallback message missing:\n%s", output)
	}
}

func TestRenderTaskErrorPageEmpty(testContext *testing.T) {
	if output := string(renderTaskErrorPage(map[string]any{"items": []any{}})); output != "暂无错误记录\n" {
		testContext.Fatalf("empty output = %q", output)
	}
}

func TestRenderFilterPathPage(testContext *testing.T) {
	output := string(renderFilterPathPage(map[string]any{
		"items": []any{"data/a.txt", "data/b/"},
		"total": float64(2), "page": float64(1), "size": float64(10),
	}))
	for _, want := range []string{"路径", "data/a.txt", "data/b/", "第 1 页 · 每页 10 条 · 共 2 条"} {
		if !strings.Contains(output, want) {
			testContext.Fatalf("output misses %q:\n%s", want, output)
		}
	}
	// Every row must be the same width; a long path must not be truncated.
	assertWorkerTables(testContext, output)
	long := strings.Repeat("deep/", 40) + "file.txt"
	wide := string(renderFilterPathPage(map[string]any{"items": []any{long}}))
	if !strings.Contains(wide, long) || strings.Contains(wide, "...") {
		testContext.Fatalf("long path truncated:\n%s", wide)
	}
	if empty := string(renderFilterPathPage(map[string]any{"items": []any{}})); empty != "暂无路径\n" {
		testContext.Fatalf("empty output = %q", empty)
	}
}

func TestTaskFilterPathsRejectsAll(testContext *testing.T) {
	_, err, calls := runBusiness(testContext, []string{"task", "filter-paths", "--task-id", "task-1", "--all"}, func(http.ResponseWriter, *http.Request) {})
	if err == nil || code(err) != 2 || err.Error() != "invalid_flag" || calls != 0 {
		testContext.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestTaskHistoryRejectsInvalidPage(testContext *testing.T) {
	for _, command := range []string{"errors", "filter-paths"} {
		for _, scenario := range []struct {
			name, response string
		}{
			{"missing items", `{}`},
			{"invalid items", `{"items":{}}`},
			{"exceeds page size", `{"items":[{},{}]}`},
		} {
			testContext.Run(command+"/"+scenario.name, func(testContext *testing.T) {
				output, err, calls := runBusiness(testContext, []string{"task", command, "--task-id", "task-1", "--size", "1"}, func(writer http.ResponseWriter, _ *http.Request) {
					io.WriteString(writer, scenario.response)
				})
				if err == nil || code(err) != 6 || err.Error() != "invalid_page_response" || calls != 1 || output != "" {
					testContext.Fatalf("output=%q err=%v calls=%d", output, err, calls)
				}
			})
		}
	}
}

func TestTaskErrorsRejectsInvalidShardID(testContext *testing.T) {
	for _, id := range []string{"bad/id", ".", ".."} {
		_, err, calls := runBusiness(testContext, []string{"task", "errors", "--task-id", "task-1", "--shard-id", id}, func(http.ResponseWriter, *http.Request) {})
		if err == nil || code(err) != 2 || err.Error() != "invalid_shard_id" || calls != 0 {
			testContext.Fatalf("id=%q err=%v calls=%d", id, err, calls)
		}
	}
}

func TestTaskHistoryEmptyPageFooter(t *testing.T) {
	for _, render := range []func(any) []byte{renderTaskErrorPage, renderFilterPathPage} {
		output := string(render(map[string]any{"items": []any{}, "page": 9, "size": 10, "total": 42}))
		if output != "当前页无数据，请检查页码\n第 9 页 · 每页 10 条 · 共 42 条\n" {
			t.Fatalf("unexpected out-of-range page: %q", output)
		}
	}
}
