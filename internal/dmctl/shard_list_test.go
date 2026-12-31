package dmctl

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestShardListWorkerMetadataStaysInShardRows(t *testing.T) {
	response := `{"items":[{"id":"shard-a","status":"running","worker_id":"worker-a","attempt_id":"attempt-a","full_path":"source:a","bytes_done":12},{"id":"shard-b","status":"failed","worker_id":"worker-b"},{"id":"shard-pending","status":"pending"},{"id":"shard-removed","status":"failed","worker_id":"worker-removed"}],"workers":[{"id":"worker-b","ip_address":"10.0.0.2","region":"region-b"},{"id":"worker-unrelated","ip_address":"10.0.0.99","region":"region-unrelated"},{"id":"worker-a","ip_address":"10.0.0.1","region":"region-a"}],"page":2,"size":4,"total":9,"has_live":true}`
	for _, format := range []string{"table", "json", "yaml"} {
		t.Run(format, func(t *testing.T) {
			output := tableCommandOutput(t, []string{"task", "shard", "list", "--task-id", "task-1", "--page", "2", "--size", "4", "-o=" + format}, "/api/tasks/task-1/shards", response)
			if format != "table" {
				var actual, expected map[string]any
				if err := yaml.Unmarshal([]byte(output), &actual); err != nil {
					t.Fatal(err)
				}
				encoded, err := json.Marshal(actual)
				if err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(encoded, &actual); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal([]byte(response), &expected); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(actual, expected) {
					t.Fatalf("structured response changed: %s", output)
				}
				return
			}
			for _, unexpected := range []string{"workers:", "worker-unrelated", "10.0.0.99", "region-unrelated", "has_live:"} {
				if strings.Contains(output, unexpected) {
					t.Fatalf("separate worker metadata leaked: %s", output)
				}
			}
			rows := map[string][]string{}
			for _, line := range strings.Split(output, "\n") {
				if !strings.HasPrefix(line, "|") {
					continue
				}
				columns := strings.Split(line, "|")
				if len(columns) != 10 {
					t.Fatalf("unexpected columns: %s", line)
				}
				for index := range columns {
					columns[index] = strings.TrimSpace(columns[index])
				}
				rows[columns[1]] = columns[2:9]
			}
			if len(rows) != 5 {
				t.Fatalf("expected one header and four shard rows: %s", output)
			}
			for id, want := range map[string][]string{
				"shard-a":       {"运行中", "worker-a", "10.0.0.1", "region-a"},
				"shard-b":       {"失败", "worker-b", "10.0.0.2", "region-b"},
				"shard-pending": {"待执行", "-", "-", "-"},
				"shard-removed": {"失败", "worker-removed", "-", "-"},
			} {
				if len(rows[id]) < 4 || !reflect.DeepEqual(rows[id][:4], want) {
					t.Fatalf("wrong worker for %s: %v", id, rows[id])
				}
			}
			if !strings.Contains(output, "第 2 页 · 每页 4 条 · 共 9 条") {
				t.Fatalf("missing pagination: %s", output)
			}
		})
	}
}

func TestShardPageHidesTaskLiveStatus(t *testing.T) {
	for _, scenario := range []struct {
		name  string
		field string
	}{
		{"live", `,"has_live":true`},
		{"settled", `,"has_live":false`},
		{"missing", ""},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			var page map[string]any
			response := `{"items":[{"id":"shard-a","status":"failed"},{"id":"shard-b","status":"running"}],"page":1,"size":10,"total":2` + scenario.field + `}`
			if err := json.Unmarshal([]byte(response), &page); err != nil {
				t.Fatal(err)
			}
			output := string(renderShardPage(page))
			if strings.Contains(output, "has_live") || strings.Contains(output, "有未结束分片") {
				t.Fatalf("task live status rendered in shard list: %s", output)
			}
			rowCount := 0
			for _, line := range strings.Split(output, "\n") {
				if !strings.HasPrefix(line, "|") {
					continue
				}
				columns := strings.Split(line, "|")
				if len(columns) != 10 {
					t.Fatalf("unexpected columns: %s", line)
				}
				rowCount++
			}
			if rowCount != 3 {
				t.Fatalf("expected one header and two shard rows: %s", output)
			}
			assertTableAlignment(t, output)
		})
	}
}

func TestShardListEmptyPageDoesNotRenderWorkers(t *testing.T) {
	output := tableCommandOutput(t, []string{"task", "shard", "list", "--task-id", "task-1"}, "/api/tasks/task-1/shards", `{"items":[],"workers":[{"id":"worker-other","ip_address":"10.0.0.9"}],"page":1,"size":10,"total":0,"has_live":false}`)
	if strings.Contains(output, "worker-other") || strings.Contains(output, "10.0.0.9") || strings.Contains(output, "| Worker") || !strings.Contains(output, "共 0 条") {
		t.Fatalf("empty shard page contains worker rows: %s", output)
	}
	if strings.Contains(output, "has_live") || strings.Contains(output, "有未结束分片") {
		t.Fatalf("empty shard page contains task live status: %s", output)
	}
}

func TestShardPageRenderingDoesNotMutateResponse(t *testing.T) {
	page := map[string]any{"items": []any{map[string]any{"id": "shard-a", "worker_id": "worker-a"}}, "workers": []any{map[string]any{"id": "worker-a", "region": "region-a"}}, "has_live": true}
	before, _ := json.Marshal(page)
	renderShardPage(page)
	after, _ := json.Marshal(page)
	if string(before) != string(after) {
		t.Fatalf("rendering mutated response: %s", after)
	}
}
