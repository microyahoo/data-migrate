package dmctl

import (
	"bytes"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"go.yaml.in/yaml/v3"
)

func TestDetailIsTheOnlyResourceViewCommand(testContext *testing.T) {
	app := application{}
	root := app.root()
	var visit func(*cobra.Command)
	visit = func(command *cobra.Command) {
		if command.Name() == "get" || command.HasAlias("get") {
			testContext.Errorf("obsolete view command: %s", command.CommandPath())
		}
		if strings.Contains(command.Example, " get ") || strings.Contains(command.Long, " get ") {
			testContext.Errorf("obsolete view example: %s", command.CommandPath())
		}
		for _, child := range command.Commands() {
			visit(child)
		}
	}
	visit(root)
	for _, resource := range []string{"task", "tasks", "task shard", "worker", "workers", "remote", "remotes"} {
		command, remaining, err := root.Find(strings.Fields(resource + " detail"))
		if err != nil || len(remaining) != 0 || command.Name() != "detail" {
			testContext.Errorf("missing detail command for %s: %v", resource, err)
		}
	}
}

func TestBusinessCommandOutputStyles(testContext *testing.T) {
	const task = `{"id":"task-1","task_type":"sync","name":"中文é任务","source_fs":"source:data","destination_fs":"dest:data","owner_display_name":"xxxx","status":"completed","bytes_done":9007199254740993}`
	const remote = `{"id":"remote-1","name":"中文é存储","type":"s3","params":{"dm_region":"aliyun","secret_access_key":"top-secret"},"mount_points":["/mnt/中文数据"],"allowed_users":["xxxx"],"sync":{"status":"succeeded","workers":[{"worker_id":"worker-1","status":"succeeded"}]}}`
	scenarios := []struct {
		args, method, path, response string
		status                       int
		want                         []string
	}{
		{"task list", "GET", "/api/tasks", `{"items":[` + task + `],"page":1,"size":10,"total":1}`, 200, []string{"任务名", "中文é任务", "xxxx"}},
		{"task detail --task-id task-1 --with-times=false", "GET", "/api/tasks/task-1", task, 200, []string{"基本信息", "9.01 PB"}},
		{"task watch --task-id task-1 --with-times=false", "GET", "/api/tasks/task-1", task, 200, []string{"基本信息", "9.01 PB"}},
		{"task create --name demo --source source:data --destination dest:data --yes", "POST", "/api/tasks/sync", task, 200, []string{"✓ 任务已创建", "基本信息"}},
		{"task stop --task-id task-1 --yes", "POST", "/api/tasks/task-1/stop", `{"id":"task-1","status":"canceling"}`, 200, []string{"✓ 已提交任务停止请求", "停止中"}},
		{"task rerun --task-id task-1 --yes", "POST", "/api/tasks/task-1/scan", `{"status":"pending"}`, 200, []string{"✓ 已提交任务重跑请求", "待执行"}},
		{"task delete --task-id task-1 --yes", "DELETE", "/api/tasks/task-1", `{"id":"task-1","status":"deleting"}`, 202, []string{"✓ 已提交任务删除请求", "删除中"}},
		{"task visibility --task-id task-1 --public=true --yes", "PUT", "/api/tasks/task-1/visibility", `{"is_public":true}`, 200, []string{"✓ 任务可见性已更新", "是"}},
		{"task share --task-id task-1 --yes", "POST", "/api/tasks/task-1/share", `{"share_token":"read-shared"}`, 200, []string{"✓ 已生成任务分享链接", "分享链接", "登录后只读访问"}},
		{"task shard list --task-id task-1", "GET", "/api/tasks/task-1/shards", `{"items":[{"id":"shard-1","status":"running"}],"page":1,"size":10,"total":1}`, 200, []string{"shard-1", "运行中"}},
		{"task shard detail --shard-id shard-1", "GET", "/api/shards/shard-1", `{"id":"shard-1","task_id":"task-1","status":"running"}`, 200, []string{"分片信息", "运行中"}},
		{"task shard progress --shard-id shard-1", "GET", "/api/shards/shard-1/progress", `{"bytes_done":1500,"transfers":2,"speed":1500}`, 200, []string{"分片进度", "完成文件数", "1.5 KB", "1.5 KB/s"}},
		{"task shard progress-batch --shard-id shard-1", "POST", "/api/shards/progress", `{"items":{"shard-1":{"bytes_done":1500,"transfers":2,"speed":1500}}}`, 200, []string{"分片 ID", "完成文件数", "1.5 KB/s"}},
		{"task shard retry --shard-id shard-1 --yes", "POST", "/api/shards/shard-1/retry", `{"id":"shard-1","status":"pending"}`, 200, []string{"✓ 已提交分片重试请求", "分片信息"}},
		{"task shard logs --shard-id shard-1", "GET", "/api/shards/shard-1/logs", `{"items":[{"occurred_at":"2026-11-11T10:42:14Z","level":"info","message":"中文é日志"}],"attempt_id":"attempt-1","expired":false,"truncated":false,"has_more":true,"next_cursor":"cursor-1"}`, 200, []string{"中文é日志", "下一页游标", "cursor-1"}},
		{"task errors --task-id task-1", "GET", "/api/tasks/task-1/errors", `{"items":[{"occurred_at":"2026-11-11T10:42:14Z","shard_id":"shard-1","attempt_id":"attempt-1","stage":"transferring","status":"failed","error":{"user_message":"中文错误","technical_message":"technical detail"}}],"total":1,"page":1,"size":10}`, 200, []string{"中文错误", "shard-1", "attempt-1", "失败"}},
		{"task filter-paths --task-id task-1", "GET", "/api/tasks/task-1/filter-paths", `{"items":["data/中文.txt","data/b/"],"total":2,"page":1,"size":100}`, 200, []string{"路径", "data/中文.txt", "data/b/"}},
		{"worker list", "GET", "/api/workers", `[` + workerDetailsFixture + `]`, 200, []string{"工作节点 ID", "rclone 版本"}},
		{"worker detail --worker-id worker-1", "GET", "/api/workers/worker-1", workerDetailsFixture, 200, []string{"基本信息", "连接与调度"}},
		{"worker resources --worker-id worker-1", "GET", "/api/workers/worker-1/resources", workerResourcesFixture, 200, []string{"资源概览", "磁盘 I/O"}},
		{"worker enable --worker-id worker-1 --yes", "POST", "/api/workers/worker-1/scheduling", workerDetailsFixture, 200, []string{"✓ 工作节点 worker-1：已启用", "调度设置"}},
		{"worker disable --worker-id worker-1 --yes", "POST", "/api/workers/worker-1/scheduling", workerDetailsFixture, 200, []string{"✓ 工作节点 worker-1：已禁用", "调度设置"}},
		{"worker update --worker-id worker-1 --max-shards 8 --yes", "POST", "/api/workers/worker-1/scheduling", workerDetailsFixture, 200, []string{"✓ 工作节点 worker-1：配置已更新", "工作节点配置", "分片上限"}},
		{"worker delete --worker-id worker-1 --yes", "DELETE", "/api/workers/worker-1", "", 204, []string{"✓ 工作节点 worker-1：已删除"}},
		{"remote list", "GET", "/api/remotes", `{"items":[` + remote + `],"page":1,"size":10,"total":1}`, 200, []string{"中文é存储", "类型", "区域"}},
		{"remote detail --remote-id remote-1", "GET", "/api/remotes/remote-1", remote, 200, []string{"基本信息", "存储配置", "工作节点配置同步", "成功", "[REDACTED]"}},
		{"remote create --name demo --type s3 --yes", "POST", "/api/remotes", `{"remote":` + remote + `}`, 201, []string{"✓ 远端存储配置已保存", "存储配置"}},
		{"remote update --remote-id remote-1 --name renamed --yes", "PUT", "/api/remotes/remote-1", `{"remote":` + remote + `}`, 200, []string{"✓ 远端存储配置已更新", "存储配置"}},
		{"remote confirm --name demo --type local --param sftp_enabled=true --param key_file=/keys/id --yes", "POST", "/api/remotes/confirm", `{"worker_id":"worker-1"}`, 200, []string{"✓ 远端存储配置校验通过（尚未保存）"}},
		{"remote delete --remote-id remote-1 --yes", "DELETE", "/api/remotes/remote-1", "", 204, []string{"✓ 远端存储已删除"}},
		{"remote fs stat --fs source:data --region aliyun", "GET", "/api/fs/stat", `{"exists":true,"is_dir":false}`, 200, []string{"路径信息", "路径存在", "是", "否"}},
		{"remote fs list-dirs --fs source:data --region aliyun", "GET", "/api/fs/list-dirs", `{"dirs":["中文é目录"]}`, 200, []string{"目录与文件", "中文é目录", "共 1 条"}},
		{"remote fs list-files --fs source:data --region aliyun", "GET", "/api/fs/list-files", `{"dirs":["中文目录"],"files":["example.txt"],"truncated":true}`, 200, []string{"目录与文件", "example.txt", "共 2 条", "结果已截断"}},
		{"region list", "GET", "/api/regions", `[{"id":"region-1","code":"aliyun","name":"中文é区域","built_in":true}]`, 200, []string{"名称", "中文é区域", "是"}},
		{"region create --code test --name demo --yes", "POST", "/api/regions", `{"id":"region-1","code":"test","name":"demo"}`, 201, []string{"✓ 区域已创建", "编码"}},
		{"region update --region-id region-1 --name renamed --yes", "PUT", "/api/regions/region-1", `{"id":"region-1","name":"renamed"}`, 200, []string{"✓ 区域已更新", "renamed"}},
		{"region delete --region-id region-1 --yes", "DELETE", "/api/regions/region-1", "", 204, []string{"✓ 区域已删除"}},
		{"pool list", "GET", "/api/pools", `{"items":[` + poolFixture + `],"page":1,"size":10,"total":1}`, 200, []string{"资源池 ID", "成员数", "工作节点数", "测试资源池"}},
		{"pool detail --pool-id pool-1", "GET", "/api/pools/pool-1", poolFixture, 200, []string{"基本信息", "成员", "xxxx", "worker-1"}},
		{"pool create --code biz_a --name 测试资源池 --yes", "POST", "/api/pools", poolFixture, 201, []string{"✓ 资源池已创建", "基本信息"}},
		{"pool update --pool-id pool-1 --name 测试资源池 --yes", "PUT", "/api/pools/pool-1", poolFixture, 200, []string{"✓ 资源池名称已更新", "测试资源池"}},
		{"pool delete --pool-id pool-1 --yes", "DELETE", "/api/pools/pool-1", "", 204, []string{"✓ 资源池已删除"}},
		{"pool members --pool-id pool-1 --member xxxx --yes", "PUT", "/api/pools/pool-1/members", poolFixture, 200, []string{"✓ 资源池成员已替换", "xxxx"}},
		{"pool workers --pool-id pool-1 --worker-id worker-1 --yes", "PUT", "/api/pools/pool-1/workers", poolFixture, 200, []string{"✓ 资源池工作节点已替换", "worker-1"}},
		{"log-level show", "GET", "/api/admin/log-level", `{"level":"info"}`, 200, []string{"级别", "info"}},
		{"log-level set --level debug --yes", "PUT", "/api/admin/log-level", `{"previous":"info","level":"debug"}`, 200, []string{"✓ Server 日志级别已更新", "原级别", "info", "级别", "debug"}},
	}
	covered := make(map[string]bool)
	for _, scenario := range scenarios {
		app := application{}
		command, _, err := app.root().Find(strings.Fields(scenario.args))
		if err != nil {
			testContext.Fatal(err)
		}
		covered[command.CommandPath()] = true
		formats := []string{"table", "json", "yaml"}
		if command.Name() == "watch" {
			formats = []string{"table", "ndjson"}
		}
		for _, format := range formats {
			testContext.Run(command.CommandPath()+"/"+format, func(testContext *testing.T) {
				args := append(strings.Fields(scenario.args), "-o="+format)
				output := workerCommandOutput(testContext, args, scenario.method, scenario.path, scenario.response, scenario.status)
				if strings.Contains(output, "top-secret") {
					testContext.Fatalf("credential leaked: %s", output)
				}
				if format != "table" {
					expected := scenario.response
					if scenario.status == http.StatusNoContent {
						expected = `{"acknowledged":true}`
					}
					decode := func(text string) any {
						var value any
						var err error
						if format == "yaml" {
							err = yaml.Unmarshal([]byte(text), &value)
						} else {
							decoder := json.NewDecoder(strings.NewReader(text))
							decoder.UseNumber()
							err = decoder.Decode(&value)
						}
						if err != nil {
							testContext.Fatal(err)
						}
						return value
					}
					want := redact(decode(expected), strings.HasSuffix(scenario.path, "/share"))
					if scenario.method == http.MethodGet && strings.HasSuffix(scenario.path, "/progress") {
						want.(map[string]any)["shard_id"] = "shard-1"
					}
					if strings.HasSuffix(scenario.path, "/share") {
						want.(map[string]any)["share_url"] = "https://dataflux.example.com/static/#/task/task-1?share=read-shared"
					}
					if !reflect.DeepEqual(decode(output), want) {
						testContext.Fatalf("structured response changed: %s", output)
					}
					return
				}
				for _, want := range scenario.want {
					if !strings.Contains(output, want) {
						testContext.Fatalf("missing %q: %s", want, output)
					}
				}
				for _, unwanted := range []string{`{"`, "source_fs", "bytes_done", "(no items)", "\t", "\x1b"} {
					if strings.Contains(output, unwanted) {
						testContext.Fatalf("inconsistent raw output %q: %s", unwanted, output)
					}
				}
				if strings.Contains(output, "+-") {
					assertWorkerTables(testContext, output)
				} else if !strings.HasPrefix(output, "✓ ") {
					testContext.Fatalf("nonempty business result must use tables: %s", output)
				}
			})
		}
	}
	var visit func(*cobra.Command)
	visit = func(command *cobra.Command) {
		if !command.HasSubCommands() && !covered[command.CommandPath()] {
			testContext.Errorf("missing output-style fixture for %s", command.CommandPath())
		}
		for _, child := range command.Commands() {
			visit(child)
		}
	}
	app := application{}
	for _, group := range app.root().Commands() {
		if group.HasSubCommands() && group.PersistentFlags().Lookup("token") != nil {
			visit(group)
		}
	}
}

func TestGenericDetailsNeverDumpNestedJSON(testContext *testing.T) {
	response := map[string]any{"中文é字段": []any{map[string]any{"path": "完整中文路径", "error": "\x1b[2J\nforged"}}}
	var buffer bytes.Buffer
	renderDetails(&buffer, response, "")
	output := buffer.String()
	if !strings.Contains(output, "完整中文路径") || strings.Contains(output, `{"`) || strings.ContainsAny(output, "\x1b\t") || strings.Contains(output, "\nforged") {
		testContext.Fatalf("unsafe or raw generic detail output: %s", output)
	}
	assertWorkerTables(testContext, output)
}

func TestSharedDisplayValues(testContext *testing.T) {
	for _, scenario := range []struct {
		field string
		value any
		want  string
	}{
		{"created_at", "2026-11-11T10:42:14.654386174Z", "2026-11-11 10:42:14Z"},
		{"last_seen", "2026-11-11T18:42:14+08:00", "2026-11-11 18:42:14+08:00"},
		{"deadline", "0001-01-01T00:00:00Z", "-"},
		{"speed", json.Number("1500"), "1.5 KB/s"},
		{"avg_speed", json.Number("0"), "0 B/s"},
		{"speed", nil, "-"},
		{"exists", true, "是"},
		{"is_dir", false, "否"},
		{"has_more", false, "否"},
		{"status", "succeeded", "成功"},
		{"status", "timed_out", "超时"},
	} {
		if got := tableCell(scenario.field, scenario.value); got != scenario.want {
			testContext.Errorf("%s: got %q, want %q", scenario.field, got, scenario.want)
		}
	}
}

func TestResourceDisplayRejectsUnexpectedShape(testContext *testing.T) {
	for _, columns := range [][]string{{"remote_details"}, {"fs_output", "stat"}} {
		var output bytes.Buffer
		app := application{out: &output}
		if err := app.emit([]any{}, columns...); err == nil || code(err) != 6 || output.Len() != 0 {
			testContext.Errorf("unexpected malformed-response result: err=%v output=%s", err, output.String())
		}
	}
}
