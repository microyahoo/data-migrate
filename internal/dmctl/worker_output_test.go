package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

const workerDetailsFixture = `{
	"id":"worker-中文é", "ip_address":"2001:db8::1234", "region":"深圳", "pool":"biz_a",
	"status":"online", "connection_state":"connected", "scheduling_state":"enabled",
	"scheduling_disabled":false, "health_state":"healthy", "active_shards":3,
	"max_shards":0, "effective_max_shards":8, "agent_version":"v0.5.1", "rclone_version":"v1.70.3",
	"last_seen":"2026-11-11T10:42:14.654386174Z", "local_mount_points":["/mnt/中文数据"],
	"warnings":["目录只读"], "agent_capabilities":["resource_metrics_v2"],
	"scheduling_reason":"operator_enabled", "resource_summary":{
		"environment":"RESOURCE_ENVIRONMENT_BARE_METAL", "cgroup_mode":"CGROUP_MODE_V1",
		"cpu_usage_cores":5.258808340895934, "memory_utilization_ratio":0.06666920050680768,
		"sample_state":"fresh", "connected":true
	}
}`

const workerResourcesFixture = `{
	"resource_summary":{
		"environment":"RESOURCE_ENVIRONMENT_BARE_METAL", "cgroup_mode":"CGROUP_MODE_V1",
		"sample_state":"fresh", "availability_state":"complete", "coverage_state":"complete",
		"pressure_state":"critical", "connected":true, "cpu_capacity_cores":96,
		"cpu_usage_cores":5.258808340895934, "cpu_utilization_ratio":0.05477925355099931,
		"service_cpu_usage_cores":4.090407931165834, "service_cpu_capacity_cores":96,
		"memory_utilization_ratio":0.06666920050680768, "disk_busy_ratio":0.03660562671677276,
		"host_load1":4, "host_load5":5.02, "host_load15":5.39,
		"received_at":"2026-11-11T10:42:14.654386174Z", "age_seconds":2.509939338,
		"resource_sequence":2124, "window_valid_duration_seconds":94.999703008,
		"collection_error_count":0
	},
	"block_device_busy_ratios":{"vda":0.03660562671677276,"vdb":0},
	"block_device_rates":{
		"vda":{"read_bytes_per_second":0,"write_bytes_per_second":515356.0163009064,"read_iops":0,"write_iops":63.40974682632222}
	},
	"network_interface_rates":{
		"eth0":{"receive_bytes_per_second":3787954863.7604275,"transmit_bytes_per_second":3692317326.1423726,"receive_packets_per_second":2640842.3286278495,"transmit_packets_per_second":199134.60933924382}
	},
	"network_packet_loss_rates":{"eth0":{"receive":0,"transmit":0}},
	"snapshot":{
		"schema_version":2, "environment":2, "cgroup_mode":2,
		"configured_sample_interval_milliseconds":5000, "resource_sequence":2124,
		"sampled_at":{"seconds":1794393734,"nanos":618525885},
		"host":{
			"memory":{"current_bytes":26626871296,"total_bytes":399387889664,"available_bytes":372761018368,"cache_bytes":66237063168,"limit_kind":2},
			"memory_status":{"state":1}
		},
		"service_cgroup":{
			"memory":{"current_bytes":23649779712,"working_set_bytes":21425373184,"cache_bytes":2225721344,"limit_kind":2,"oom_total":0},
			"memory_status":{"state":1}
		},
		"rclone_process":{
			"process":{"pid":120820,"threads":152,"resident_memory_bytes":20575121408,"read_bytes_total":1930289152,"write_bytes_total":278929408},
			"process_status":{"state":1}
		},
		"block_devices":[{"device_id":"vda","status":{"state":1}},{"device_id":"vdb","status":{"state":2,"error_code":1,"error_message":"设备权限不足"}}],
		"network_interfaces":[{"interface_id":"eth0","status":{"state":1}}],
		"filesystems":[{"path":"/mnt/中文é数据","filesystem_type":"ext4","total_bytes":1000000000,"available_bytes":750000000,"status":{"state":1}}],
		"rclone_info":{
			"binary":"/usr/local/lib/dataflux-agent/rclone", "config_file":"/var/lib/dataflux-agent/rclone.conf",
			"log_file":"/var/lib/dataflux-agent/logs/rclone/rclone.log", "log_level":"INFO", "supervise":true,
			"transfer_speed_bytes_per_second":3886651231.8524113, "bytes_transferred_total":9007199254740993,
			"transfers_completed_total":1124532, "transfers_in_progress":240, "transfers_pending":200480,
			"retry_errors":1, "last_error":"Too Many Requests"
		}
	}
}`

func workerCommandOutput(testContext *testing.T, args []string, method, path, response string, status int) string {
	testContext.Helper()
	client := newHTTP()
	calls := 0
	client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		calls++
		if request.Method != method || request.URL.EscapedPath() != path || request.Header.Get("Authorization") != "Bearer fixture-token" {
			testContext.Fatalf("unexpected request: %s %s", request.Method, request.URL)
		}
		return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(response))}, nil
	})
	var output bytes.Buffer
	app := application{store: remoteTestStore(testContext), http: client, out: &output}
	command := app.root()
	command.SetArgs(append(args, "--token=fixture-token"))
	if err := command.ExecuteContext(context.Background()); err != nil {
		testContext.Fatal(err)
	}
	if calls != 1 {
		testContext.Fatalf("expected one request, got %d", calls)
	}
	return output.String()
}

func TestWorkerHumanOutput(testContext *testing.T) {
	for _, scenario := range []struct {
		name, path, response string
		want, sections       []string
	}{
		{"list", "/api/workers", "[" + workerDetailsFixture + "]", []string{"工作节点 ID", "worker-中文é", "2001:db8::1234", "已连接", "分片上限", "rclone 版本", "v1.70.3", "共 1 个工作节点"}, nil},
		{"detail", "/api/workers/worker-1", workerDetailsFixture, []string{"worker-中文é", "跟随全局默认", "2026-11-11 10:42:14Z", "裸金属", "5.26 核", "6.67%", "/mnt/中文数据", "operator_enabled"}, []string{"基本信息", "连接与调度", "挂载与告警", "资源概览", "CPU 与内存", "连接与配置"}},
		{"resources", "/api/workers/worker-1/resources", workerResourcesFixture, []string{"裸金属", "实时", "严重", "5.48%", "3.66%", "3.79 GB/s", "515.36 KB/s", "63.41", "0 B/s", "0%", "25%", "无上限", "399.39 GB", "20.58 GB", "9.01 PB", "Too Many Requests", "设备权限不足", "权限不足", "快照/磁盘/vdb/状态", "2026-11-11 10:42:14Z", "2.51 秒", "5 秒"}, []string{"资源概览", "CPU 与内存", "内存", "磁盘 I/O", "网络", "文件系统", "rclone 传输", "rclone 进程", "快照信息", "采集告警"}},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			args := []string{"worker", scenario.name}
			if scenario.name != "list" {
				args = append(args, "--worker-id=worker-1")
			}
			output := workerCommandOutput(testContext, args, http.MethodGet, scenario.path, scenario.response, http.StatusOK)
			for _, want := range scenario.want {
				if !strings.Contains(output, want) {
					testContext.Fatalf("missing %q: %s", want, output)
				}
			}
			for _, unwanted := range []string{"RESOURCE_ENVIRONMENT_", "CGROUP_MODE_", "cpu_usage_cores", "5.258808340895934", `{"sampled_at"`} {
				if strings.Contains(output, unwanted) {
					testContext.Fatalf("raw resource data leaked into readable output: %s", output)
				}
			}
			assertWorkerTables(testContext, output, scenario.sections...)
		})
	}
}

func assertWorkerTables(testContext *testing.T, output string, sections ...string) {
	testContext.Helper()
	for _, table := range strings.Split(strings.TrimSpace(output), "\n\n") {
		width := -1
		for _, line := range strings.Split(table, "\n") {
			if !strings.HasPrefix(line, "+") && !strings.HasPrefix(line, "|") {
				continue
			}
			if width >= 0 && displayWidth(line) != width {
				testContext.Fatalf("misaligned Worker table: %s", output)
			}
			width = displayWidth(line)
			for _, section := range sections {
				if strings.Trim(line, "| ") == section && strings.Count(line, "|") != 2 {
					testContext.Fatalf("section title must span the entire row: %s", line)
				}
			}
		}
	}
	for _, section := range sections {
		found := false
		for _, line := range strings.Split(output, "\n") {
			if strings.HasPrefix(line, "|") && strings.Trim(line, "| ") == section {
				found = true
			}
		}
		if !found {
			testContext.Fatalf("missing full-width section %q: %s", section, output)
		}
	}
}

func TestWorkerActionHumanOutput(testContext *testing.T) {
	for _, scenario := range []struct{ action, message string }{
		{"enable", "已启用新分片调度"}, {"disable", "已禁用新分片调度"},
		{"update", "配置已更新"}, {"delete", "已删除掉线注册记录"},
	} {
		testContext.Run(scenario.action, func(testContext *testing.T) {
			args := []string{"worker", scenario.action, "--worker-id=worker-1", "--yes"}
			method, path, response, status := http.MethodPost, "/api/workers/worker-1/scheduling", workerDetailsFixture, http.StatusOK
			if scenario.action == "update" {
				args = append(args, "--max-shards=8")
			}
			if scenario.action == "delete" {
				method, path, response, status = http.MethodDelete, "/api/workers/worker-1", "", http.StatusNoContent
			}
			output := workerCommandOutput(testContext, args, method, path, response, status)
			if !strings.HasPrefix(output, "✓ 工作节点 worker-1："+scenario.message) || strings.Contains(output, "acknowledged") {
				testContext.Fatalf("unexpected acknowledgment: %s", output)
			}
			if scenario.action == "update" {
				assertWorkerTables(testContext, output, "工作节点配置")
			} else if scenario.action != "delete" {
				assertWorkerTables(testContext, output, "调度设置")
			}
		})
	}
}

func TestWorkerStructuredOutputUnchanged(testContext *testing.T) {
	for _, format := range []string{"json", "yaml"} {
		for _, scenario := range []struct{ command, method, path, response string }{
			{"list", http.MethodGet, "/api/workers", "[" + workerDetailsFixture + "]"},
			{"detail", http.MethodGet, "/api/workers/worker-1", workerDetailsFixture},
			{"resources", http.MethodGet, "/api/workers/worker-1/resources", workerResourcesFixture},
			{"enable", http.MethodPost, "/api/workers/worker-1/scheduling", workerDetailsFixture},
			{"disable", http.MethodPost, "/api/workers/worker-1/scheduling", workerDetailsFixture},
			{"update", http.MethodPost, "/api/workers/worker-1/scheduling", workerDetailsFixture},
		} {
			testContext.Run(scenario.command+"/"+format, func(testContext *testing.T) {
				args := []string{"worker", scenario.command, "-o=" + format}
				if scenario.command != "list" {
					args = append(args, "--worker-id=worker-1")
				}
				if scenario.method == http.MethodPost {
					args = append(args, "--yes")
				}
				if scenario.command == "update" {
					args = append(args, "--max-shards=8")
				}
				output := workerCommandOutput(testContext, args, scenario.method, scenario.path, scenario.response, http.StatusOK)
				var actual, expected any
				decode := func(data string, target *any) error {
					if format == "yaml" {
						return yaml.Unmarshal([]byte(data), target)
					}
					decoder := json.NewDecoder(strings.NewReader(data))
					decoder.UseNumber()
					return decoder.Decode(target)
				}
				if err := decode(output, &actual); err != nil {
					testContext.Fatal(err)
				}
				if err := decode(scenario.response, &expected); err != nil {
					testContext.Fatal(err)
				}
				if !reflect.DeepEqual(actual, expected) {
					testContext.Fatalf("structured Worker response changed: %s", output)
				}
			})
		}
	}
}

func TestWorkerResourceMissingValues(testContext *testing.T) {
	for _, scenario := range []struct{ response, want string }{
		{`{}`, "暂无资源采样"},
		{`{"resource_summary":{"sample_state":"missing","availability_state":"unavailable","connected":false}}`, "无采样"},
		{`{"snapshot":{"environment":2,"cgroup_mode":2,"rclone_info":{"transfer_speed_bytes_per_second":0,"retry_errors":0}}}`, "0 B/s"},
		{`{"network_interface_rates":{"eth0":{"receive_bytes_per_second":0}}}`, "0 B/s"},
	} {
		output := workerCommandOutput(testContext, []string{"worker", "resources", "--worker-id=worker-1"}, http.MethodGet, "/api/workers/worker-1/resources", scenario.response, http.StatusOK)
		if !strings.Contains(output, scenario.want) || strings.Contains(output, "null") || strings.Contains(output, "NaN") {
			testContext.Fatalf("unexpected missing-data rendering: %s", output)
		}
	}
	if output := string(renderWorkerOutput([]any{}, "worker_list")); output != "暂无工作节点\n" {
		testContext.Fatalf("unexpected empty list: %s", output)
	}
}

func TestWorkerRenderingDoesNotMutateResponse(testContext *testing.T) {
	for _, scenario := range []struct{ response, mode string }{
		{workerDetailsFixture, "worker_details"}, {workerResourcesFixture, "worker_resources"},
	} {
		var response any
		decoder := json.NewDecoder(strings.NewReader(scenario.response))
		decoder.UseNumber()
		if err := decoder.Decode(&response); err != nil {
			testContext.Fatal(err)
		}
		before, _ := json.Marshal(response)
		renderWorkerOutput(response, scenario.mode)
		after, _ := json.Marshal(response)
		if !bytes.Equal(before, after) {
			testContext.Fatal("Worker rendering mutated the response")
		}
	}
}

func TestWorkerDetailEscapesControlCharacters(testContext *testing.T) {
	output := string(renderWorkerDetails(map[string]any{
		"id": "worker\nforged", "warnings": []any{"\x1b[2J\nforged"},
		"extra": map[string]any{"\x1b[2J": "\tforged"},
	}))
	if strings.ContainsAny(output, "\x1b\t") || strings.Contains(output, "\nforged") || !strings.Contains(output, `worker\nforged`) {
		testContext.Fatalf("Worker output contains terminal control sequences: %q", output)
	}
	assertWorkerTables(testContext, output, "基本信息", "挂载与告警", "其他信息")
}
