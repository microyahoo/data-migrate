package dmctl

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestHumanReadableByteCounts(t *testing.T) {
	for _, scenario := range []struct{ raw, want string }{
		{"0", "0 B"}, {"12", "12 B"}, {"999", "999 B"},
		{"1000", "1 KB"}, {"1024", "1.02 KB"}, {"1500", "1.5 KB"},
		{"1000000", "1 MB"}, {"1500000000", "1.5 GB"},
		{"1234567890123", "1.23 TB"}, {"9007199254740993", "9.01 PB"},
		{"1000000000000000000", "1 EB"}, {"18446744073709551615", "18.45 EB"},
		{"999994", "999.99 KB"}, {"999995", "1 MB"},
		{"999999999999999999", "1 EB"}, {"-1", "-1"}, {"unknown", "unknown"},
	} {
		t.Run(scenario.raw, func(t *testing.T) {
			var value any = json.Number(scenario.raw)
			if scenario.raw == "unknown" {
				value = scenario.raw
			}
			for _, field := range []string{"bytes_done", "bytes_total", "total_bytes", "shard_bytes_done", "transferred_bytes", "bytes_done_prev"} {
				if got := tableCell(field, value); got != scenario.want {
					t.Fatalf("%s(%s)=%s, want %s", field, scenario.raw, got, scenario.want)
				}
			}
		})
	}
	for _, value := range []any{nil, ""} {
		if got := tableCell("bytes_done", value); got != "-" {
			t.Fatalf("missing count shown as %s", got)
		}
	}
	for _, field := range []string{"files_done", "total_files", "size"} {
		if got := tableCell(field, json.Number("1500")); got != "1500" {
			t.Fatalf("unrelated field %s changed to %s", field, got)
		}
	}
	for _, field := range []string{"speed", "avg_speed"} {
		if got := tableCell(field, json.Number("1500")); got != "1.5 KB/s" {
			t.Fatalf("%s has inconsistent rate units: %s", field, got)
		}
	}
}

func TestShardListFormatsByteCountsOnlyForHumanOutput(t *testing.T) {
	response := `{"items":[{"id":"shard-1","status":"running","bytes_done":1500000000}],"page":1,"size":10,"total":1}`
	for _, format := range []string{"table", "json", "yaml"} {
		output := tableCommandOutput(t, []string{"task", "shard", "list", "--task-id", "task-1", "-o=" + format}, "/api/tasks/task-1/shards", response)
		want := "1500000000"
		if format == "table" {
			want = "1.5 GB"
		}
		if !strings.Contains(output, want) {
			t.Fatalf("wrong %s byte display: %s", format, output)
		}
	}
}
