package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
)

func runBusiness(testContext *testing.T, args []string, handler http.HandlerFunc) (string, error, int32) {
	testContext.Helper()
	testContext.Setenv("DMCTL_USERNAME", "")
	testContext.Setenv("DMCTL_PASSWORD", "")
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		calls.Add(1)
		if request.Header.Get("Authorization") != "Bearer fixture-token" {
			testContext.Error("missing explicit token")
		}
		handler(writer, request)
	}))
	defer server.Close()
	var output bytes.Buffer
	app := application{store: remoteTestStore(testContext), http: environmentHTTP(testContext, server), out: &output}
	root := app.root()
	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	root.SetArgs(append(args, "--token=fixture-token", "-o=json"))
	err := root.ExecuteContext(context.Background())
	return output.String(), err, calls.Load()
}

func TestBusinessCommandRoutes(testContext *testing.T) {
	for _, scenario := range []struct {
		args, method, route, body, response string
		status                              int
	}{
		{"tasks list --type sync --page 2 --size 3 --status running --status failed --owner alice --mine --q dataset", "GET", "/api/tasks?mine=true&owner=alice&page=2&q=dataset&size=3&status=running&status=failed&task_type=sync", "", `{"items":[],"total":4,"page":2,"size":3,"facets":{"owners":[{"value":"alice","label":"alice"}]}}`, 200},
		{"tasks detail --task-id task-1 --type sync", "GET", "/api/tasks/task-1", "", `{"id":"task-1","task_type":"sync","status":"running","filter_paths_count":12}`, 200},
		{"task detail --task-id task-1 --share read-share", "GET", "/api/tasks/task-1?share=read-share", "", `{"id":"task-1","status":"completed"}`, 200},
		{"tasks shard list --task-id task-1 --worker worker-1 --status failed --path a/b", "GET", "/api/tasks/task-1/shards?page=1&path=a%2Fb&size=10&status=failed&worker=worker-1", "", `{"items":[],"workers":[],"total":0}`, 200},
		{"task shard list --task-id task-1 --share read-share", "GET", "/api/tasks/task-1/shards?page=1&share=read-share&size=10", "", `{"items":[]}`, 200},
		{"tasks shards list --task-id task-1", "GET", "/api/tasks/task-1/shards?page=1&size=10", "", `{"items":[]}`, 200},
		{"tasks errors --task-id task-1", "GET", "/api/tasks/task-1/errors?page=1&size=10", "", `{"items":[],"total":0,"page":1,"size":10}`, 200},
		{"task errors --task-id task-1 --shard-id shard-1 --page 2 --size 20 --share read-share", "GET", "/api/tasks/task-1/errors?page=2&shard_id=shard-1&share=read-share&size=20", "", `{"items":[],"total":0,"page":2,"size":20}`, 200},
		{"tasks filter-paths --task-id task-1", "GET", "/api/tasks/task-1/filter-paths?page=1&size=10", "", `{"items":["a.txt"],"total":1,"page":1,"size":10}`, 200},
		{"task filter-paths --task-id task-1 --page 2 --size 1 --share read-share", "GET", "/api/tasks/task-1/filter-paths?page=2&share=read-share&size=1", "", `{"items":["b.txt"],"total":2,"page":2,"size":1}`, 200},
		{"task shard progress --shard-id shard-1", "GET", "/api/shards/shard-1/progress", "", `{"bytes_done":12,"transfers":1,"speed":3}`, 200},
		{"tasks create --name demo --source src:path --destination dst:path --dry-run --yes", "POST", "/api/tasks/sync", `{"name":"demo","source_fs":"src:path","destination_fs":"dst:path","dry_run":true}`, `{"id":"task-1","status":"pending"}`, 200},
		{"tasks create --type landing --name demo --source src:path --destination dst:path --yes", "POST", "/api/tasks/landing", `{"name":"demo","source_fs":"src:path","destination_fs":"dst:path"}`, `{"id":"task-1","status":"pending"}`, 201},
		{"tasks create --type warmup --name demo --source src:path --destination dst:path --yes", "POST", "/api/tasks/warmup", `{"name":"demo","source_fs":"src:path","destination_fs":"dst:path"}`, `{"id":"task-1","status":"pending"}`, 201},
		{"tasks create --type insight --name demo --source src:path --yes", "POST", "/api/tasks/insight", `{"name":"demo","source_fs":"src:path"}`, `{"id":"task-1","status":"pending"}`, 200},
		{"tasks stop --task-id task-1 --yes", "POST", "/api/tasks/task-1/stop", "", `{"id":"task-1","status":"canceling"}`, 200},
		{"tasks delete --task-id task-1 --yes", "DELETE", "/api/tasks/task-1", "", `{"id":"task-1","status":"deleting"}`, 202},
		{"tasks share --task-id task-1 --yes", "POST", "/api/tasks/task-1/share", "", `{"share_token":"intentional-share"}`, 200},
		{"tasks visibility --task-id task-1 --public=false --yes", "PUT", "/api/tasks/task-1/visibility", `{"is_public":false}`, `{"is_public":false}`, 200},
		{"task visibility --task-id task-1 --public=true --yes", "PUT", "/api/tasks/task-1/visibility", `{"is_public":true}`, `{"is_public":true}`, 200},
		{"task shard retry --shard-id shard-1 --yes", "POST", "/api/shards/shard-1/retry", "", `{"id":"shard-1","status":"pending"}`, 200},
		{"task shard progress-batch --shard-id shard-1 --shard-id shard-2", "POST", "/api/shards/progress", `{"ids":["shard-1","shard-2"]}`, `{"items":{}}`, 200},
		{"worker list", "GET", "/api/workers", "", `[{"id":"worker-1","status":"online"}]`, 200},
		{"workers detail --worker-id worker-1", "GET", "/api/workers/worker-1", "", `{"id":"worker-1"}`, 200},
		{"workers resources --worker-id worker-1", "GET", "/api/workers/worker-1/resources", "", `{"resource_summary":{"state":"stale"}}`, 200},
		{"workers update --worker-id worker-1 --max-shards 0 --region aliyun --yes", "POST", "/api/workers/worker-1/scheduling", `{"max_shards":0,"region":"aliyun"}`, `{"id":"worker-1"}`, 200},
		{"workers disable --worker-id worker-1 --yes", "POST", "/api/workers/worker-1/scheduling", `{"disabled":true}`, `{"id":"worker-1"}`, 200},
		{"workers enable --worker-id worker-1 --yes", "POST", "/api/workers/worker-1/scheduling", `{"disabled":false}`, `{"id":"worker-1"}`, 200},
		{"workers delete --worker-id worker-1 --yes", "DELETE", "/api/workers/worker-1", "", "", 204},
		{"region list", "GET", "/api/regions", "", `{"items":[{"id":"builtin:aliyun","code":"aliyun","built_in":true}]}`, 200},
		{"regions create --code test-region --name Test --yes", "POST", "/api/regions", `{"code":"test-region","name":"Test"}`, `{"id":"region-1","code":"test-region"}`, 201},
		{"regions update --region-id region-1 --name New --yes", "PUT", "/api/regions/region-1", `{"name":"New"}`, `{"id":"region-1"}`, 200},
		{"regions delete --region-id region-1 --yes", "DELETE", "/api/regions/region-1", "", "", 204},
		{"remote list --page 3 --size 2", "GET", "/api/remotes?page=3&size=2", "", `{"items":[],"total":4}`, 200},
		{"remotes detail --remote-id remote-1", "GET", "/api/remotes/remote-1", "", `{"id":"remote-1","params":{"dm_region":"aliyun"}}`, 200},
		{"remotes create --name source --type local --param dm_region=aliyun --mount /data --allow-user alice --yes", "POST", "/api/remotes", `{"name":"source","type":"local","params":{"dm_region":"aliyun"},"mount_points":["/data"],"allowed_users":["alice"]}`, `{"remote":{"id":"remote-1"}}`, 201},
		{"remotes update --remote-id remote-1 --name new-name --yes", "PUT", "/api/remotes/remote-1", `{"name":"new-name"}`, `{"remote":{"id":"remote-1"}}`, 200},
		{"remotes confirm --name source --type local --param sftp_enabled=true --param key_file=/keys/id --yes", "POST", "/api/remotes/confirm", `{"name":"source","type":"local","params":{"sftp_enabled":"true","key_file":"/keys/id"}}`, `{"worker_id":"worker-1"}`, 200},
		{"remotes delete --remote-id remote-1 --yes", "DELETE", "/api/remotes/remote-1", "", "", 204},
		{"remote fs stat --fs source:path --region aliyun", "GET", "/api/fs/stat?fs=source%3Apath&region=aliyun", "", `{"exists":false}`, 200},
		{"remote fs list-dirs --fs source: --remote sub/path --region aliyun", "GET", "/api/fs/list-dirs?fs=source%3A&region=aliyun&remote=sub%2Fpath", "", `{"dirs":[]}`, 200},
		{"remote fs list-files --fs source: --search test --region aliyun", "GET", "/api/fs/list-files?fs=source%3A&region=aliyun&search=test", "", `{"dirs":[],"files":[],"truncated":false}`, 200},
	} {
		testContext.Run(scenario.args, func(testContext *testing.T) {
			output, err, calls := runBusiness(testContext, strings.Fields(scenario.args), func(writer http.ResponseWriter, request *http.Request) {
				if request.Method != scenario.method || request.URL.String() != scenario.route {
					testContext.Errorf("got %s %s; want %s %s", request.Method, request.URL.String(), scenario.method, scenario.route)
				}
				body, _ := io.ReadAll(request.Body)
				if scenario.body == "" {
					if len(body) != 0 {
						testContext.Errorf("unexpected request body: %s", body)
					}
				} else {
					var actual, expected any
					if json.Unmarshal(body, &actual) != nil || json.Unmarshal([]byte(scenario.body), &expected) != nil || !reflect.DeepEqual(actual, expected) {
						testContext.Errorf("wrong body: %s", body)
					}
				}
				writer.WriteHeader(scenario.status)
				io.WriteString(writer, scenario.response)
			})
			if err != nil || calls != 1 || !json.Valid([]byte(output)) {
				testContext.Fatalf("calls=%d error=%v output=%q", calls, err, output)
			}
			if strings.Contains(scenario.args, "tasks share") && !strings.Contains(output, "intentional-share") {
				testContext.Fatal("explicit share credential was suppressed")
			}
		})
	}
}

func TestBusinessRejectsInvalidInputBeforeHTTP(testContext *testing.T) {
	for _, args := range []string{
		"tasks list --size 101", "tasks list --page 0", "tasks list --page 1000001", "tasks list --type invalid", "tasks list --all",
		"tasks list --time-field invalid", "tasks list --time-from 2026-11-01 --time-field created_at",
		"tasks detail ../task", "tasks detail task/1", "tasks detail task%2f1", "tasks detail --task-id task-1 --type invalid",
		"tasks create --yes", "tasks create --name demo --source src: --yes", "tasks create --type invalid --yes",
		"tasks create --type insight --name demo --source src: --destination dst: --yes",
		"tasks create --type insight --name demo --source src: --dry-run --yes",
		"tasks create --interactive --name demo", "tasks create --interactive --yes", "tasks create --name demo --source src: --destination dst:",
		"tasks create --name demo --source src: --destination dst: --transfers 65 --yes",
		"tasks create --name demo --source src: --destination dst: --manifest-mode --yes",
		"tasks create --name demo --source src: --destination dst: --manifest-mode --filter-type all --yes",
		"tasks create --name demo --source src: --destination dst: --manifest-mode --filter-type file_list --path item --yes",
		"tasks create --type insight --name demo --source src: --manifest-mode --filter-type file_list --yes",
		"tasks create --type warmup --name demo --source src: --destination dst: --manifest-mode --filter-type dir_list --yes",
		"tasks update --task-id task-1 --yes", "tasks update --task-id task-1 --max-shards-per-worker=-1 --yes", "tasks update --task-id task-1 --file=no-file --priority=1 --yes",
		"tasks stop --task-id task-1", "tasks rerun --task-id task-1", "tasks delete --task-id task-1", "tasks share --task-id task-1", "tasks visibility --task-id task-1 --yes",
		"task visibility --task-id task-1 --public=invalid --yes", "task visibility --task-id ../bad --public=true --yes",
		"task shard list --task-id task-1 --all", "task shard logs --shard-id shard-1 --limit 201", "task shard logs --shard-id shard-1 --limit 0", "task shard logs --shard-id shard-1 --cursor next",
		"task shard logs --shard-id shard-1 --attempt ../bad", "task shard logs --shard-id shard-1 --follow", "task shard retry --shard-id shard-1", "task shard progress-batch",
		"workers update --worker-id worker-1 --yes", "workers delete --worker-id worker-1", "workers list --page 2",
		"regions create --code code --yes", "regions delete --region-id region-1", "regions update --region-id builtin:aliyun --name renamed --yes",
		"remotes create --yes", "remotes update --remote-id remote-1 --yes", "remotes create --name src --type s3 --param invalid --yes",
		"remotes create --name src --type s3 --param key=a --param key=b --yes", "remotes create --name src --type s3 --file remote.json --yes",
		"remotes delete --remote-id remote-1", "remote fs stat --fs source:", "tasks upload-paths --task-id task-1 --source src:list --yes",
		"tasks upload-paths --task-id task-1 --source src:list --file local --list-type file --yes",
	} {
		testContext.Run(args, func(testContext *testing.T) {
			output, err, calls := runBusiness(testContext, strings.Fields(args), func(http.ResponseWriter, *http.Request) {
				testContext.Error("invalid input reached HTTP")
			})
			if err == nil || code(err) != 2 || output != "" || calls != 0 {
				testContext.Fatalf("error=%v calls=%d output=%q", err, calls, output)
			}
		})
	}
}

func TestBusinessWriteFailuresNeverReplay(testContext *testing.T) {
	for _, scenario := range []struct {
		name, body   string
		status, code int
	}{
		{"unauthorized", "secret", 401, 3}, {"forbidden", "secret", 403, 3}, {"missing", "secret", 404, 4},
		{"conflict", "secret", 409, 5}, {"invalid", "secret", 422, 5}, {"gateway timeout", "secret", 504, 8},
		{"request timeout", "secret", 408, 8}, {"server", "secret", 500, 8}, {"redirect", "secret", 307, 8},
		{"invalid success", "<html>secret</html>", 200, 8}, {"null success", "null", 200, 8},
		{"empty ack", "{}", 200, 8}, {"wrong ack", `{"unexpected":true}`, 200, 8},
		{"oversized", strings.Repeat("s", responseLimit+1), 200, 8},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			output, err, calls := runBusiness(testContext, []string{"tasks", "stop", "--task-id", "task-1", "--yes"}, func(writer http.ResponseWriter, request *http.Request) {
				writer.WriteHeader(scenario.status)
				io.WriteString(writer, scenario.body)
			})
			if err == nil || code(err) != scenario.code || calls != 1 || output != "" || strings.Contains(err.Error(), "secret") {
				testContext.Fatalf("error=%v calls=%d output=%q", err, calls, output)
			}
		})
	}
	for _, cancel := range []bool{false, true} {
		calls := 0
		ctx, cancelContext := context.WithCancel(context.Background())
		client := api{newHTTP(), "https://fixture.invalid"}
		client.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
			calls++
			if request.GetBody != nil {
				testContext.Error("write body is replayable")
			}
			if cancel {
				cancelContext()
			}
			return nil, errors.New("sensitive network failure")
		})
		_, err := client.exchange(ctx, "POST", "/api/tasks/sync", "test", strings.NewReader(`{}`), "application/json", 100, true)
		cancelContext()
		if err == nil || code(err) != 8 || calls != 1 {
			testContext.Fatalf("error=%v calls=%d", err, calls)
		}
	}
}

func TestLogsSingleWindowAndUnavailableStates(testContext *testing.T) {
	for _, state := range []string{"", "not_started", "expired", "agent_offline", "agent_unsupported", "timeout", "agent_error"} {
		testContext.Run(state, func(testContext *testing.T) {
			output, err, calls := runBusiness(testContext, []string{"task", "shard", "logs", "--shard-id", "shard-1", "--attempt", "attempt-1", "--cursor", "opaque+/=", "--limit", "2"}, func(writer http.ResponseWriter, request *http.Request) {
				query := request.URL.Query()
				if request.URL.Path != "/api/shards/shard-1/logs" || query.Get("cursor") != "opaque+/=" || query.Get("attempt_id") != "attempt-1" || query.Get("limit") != "2" {
					testContext.Errorf("wrong query %s", request.URL)
				}
				json.NewEncoder(writer).Encode(record{"attempt_id": "attempt-1", "attempts": []any{}, "items": []any{}, "next_cursor": "next", "has_more": true, "truncated": true, "expired": state == "expired", "state": state})
			})
			if calls != 1 || !strings.Contains(output, `"has_more":true`) || !strings.Contains(output, `"truncated":true`) {
				testContext.Fatalf("calls=%d output=%s", calls, output)
			}
			wantFailure := state != "" && state != "not_started"
			if (err != nil) != wantFailure || err != nil && code(err) != 5 {
				testContext.Fatalf("state=%s error=%v", state, err)
			}
		})
	}
}

func TestManifestUploadRequests(testContext *testing.T) {
	file := filepath.Join(testContext.TempDir(), "paths.txt")
	content := strings.Repeat("dir/file.txt\n", 10000)
	if err := os.WriteFile(file, []byte(content), 0600); err != nil {
		testContext.Fatal(err)
	}
	for _, remote := range []bool{false, true} {
		args := []string{"tasks", "create", "--name", "fixture", "--source", "src:", "--destination", "dst:", "--list-type", "file", "--yes"}
		if remote {
			args = append(args, "--manifest-source", "source:paths.txt", "--region", "aliyun")
		} else {
			args = append(args, "--manifest-file", file)
		}
		output, err, calls := runBusiness(testContext, args, func(writer http.ResponseWriter, request *http.Request) {
			if request.Method == "POST" && request.URL.Path == "/api/tasks/sync" {
				var body record
				if json.NewDecoder(request.Body).Decode(&body) != nil || body["manifest_mode"] != true || body["filter_type"] != "file_list" {
					testContext.Fatalf("incorrect manifest creation: %v", body)
				}
				io.WriteString(writer, `{"id":"task-1"}`)
				return
			}
			if request.Method == "GET" && request.URL.Path == "/api/tasks/task-1" {
				io.WriteString(writer, `{"id":"task-1","manifest_mode":true}`)
				return
			}
			if request.Method != "POST" || request.URL.Path != "/api/tasks/task-1/paths-file" {
				testContext.Fatalf("unexpected request %s %s", request.Method, request.URL)
			}
			reader, err := request.MultipartReader()
			if err != nil {
				testContext.Fatal(err)
			}
			fields := map[string]string{}
			order := []string{}
			for {
				part, err := reader.NextPart()
				if err == io.EOF {
					break
				}
				if err != nil {
					testContext.Fatal(err)
				}
				data, _ := io.ReadAll(part)
				order = append(order, part.FormName())
				fields[part.FormName()] = string(data)
			}
			if fields["list_type"] != "file_list" || order[0] != "list_type" {
				testContext.Fatal("missing explicit list type before file part")
			}
			if remote {
				if fields["source_fs"] != "source:paths.txt" || fields["region"] != "aliyun" || len(fields) != 3 {
					testContext.Fatalf("unexpected remote form: %#v", fields)
				}
			} else if fields["file"] != content || len(fields) != 2 {
				testContext.Fatal("local file not streamed in full")
			}
			writer.WriteHeader(202)
			io.WriteString(writer, `{"task_id":"task-1","status":"importing"}`)
		})
		if err != nil || calls != 3 || !strings.Contains(output, "importing") {
			testContext.Fatalf("error=%v calls=%d output=%q", err, calls, output)
		}
	}
	output, err, calls := runBusiness(testContext, []string{"tasks", "create", "--name", "fixture", "--source", "src:", "--destination", "dst:", "--list-type", "dir", "--manifest-file", file, "--yes"}, func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == "POST" && request.URL.Path == "/api/tasks/sync" {
			io.WriteString(writer, `{"id":"task-1"}`)
			return
		}
		if request.Method != "GET" {
			testContext.Error("uploaded to non-manifest task")
		}
		io.WriteString(writer, `{"id":"task-1","manifest_mode":false}`)
	})
	if err == nil || code(err) != 8 || calls != 2 || !strings.Contains(output, `"task_id":"task-1"`) {
		testContext.Fatalf("error=%v calls=%d output=%q", err, calls, output)
	}
}

func TestOutputRedactionAndPrecision(testContext *testing.T) {
	data := `{"id":"task-1","share_token":"hidden-share","bytes_done":9007199254740993,"params":{"dm_region":"aliyun","access_key_id":"hidden-key","secret_access_key":"hidden-secret","password":"hidden-password","key_pem":"hidden-key-pem","unknown_credential":"hidden-unknown"}}`
	result, err := decodeResponse([]byte(data), false)
	if err != nil {
		testContext.Fatal(err)
	}
	for _, format := range []string{"json", "yaml", "table"} {
		var output bytes.Buffer
		app := application{out: &output, format: format}
		if err := app.emit(redact(result, false)); err != nil {
			testContext.Fatal(err)
		}
		byteText := "9007199254740993"
		if format == "table" {
			byteText = "9.01 PB"
		}
		if strings.Contains(output.String(), "hidden-") || !strings.Contains(output.String(), byteText) || !strings.Contains(output.String(), "aliyun") {
			testContext.Fatalf("invalid %s output: %s", format, output.String())
		}
		if format == "yaml" {
			var document map[string]any
			if yaml.Unmarshal(output.Bytes(), &document) != nil || document["bytes_done"] != 9007199254740993 {
				testContext.Fatalf("YAML numeric precision lost: %#v", document)
			}
		}
	}
	if bytes.Contains(renderTable(map[string]any{"name": "\x1b[2J\nforged"}), []byte{27}) || strings.Contains(cell("a\nb"), "\n") {
		testContext.Fatal("terminal control sequence not escaped")
	}
	errors := map[string]any{"items": []any{
		map[string]any{"shard_id": "shard-1", "error": map[string]any{"user_message": "copy failed\nforged", "technical_message": "\x1b[2Jdenied"}},
		map[string]any{"shard_id": "shard-2", "error": nil},
	}}
	table := string(renderTable(errors))
	if strings.Contains(table, "\x1b") || strings.Contains(table, "copy failed\nforged") || !strings.Contains(table, `copy failed\nforged`) || !strings.Contains(table, "shard-2") {
		testContext.Fatalf("invalid nested error table: %q", table)
	}
}

func TestRequestObjectsAndOmittedFields(testContext *testing.T) {
	for _, scenario := range []struct {
		content, command string
		valid            bool
	}{
		{"name: demo\nsource_fs: 'source:path'\ndestination_fs: 'dest:path'\ndry_run: false\n", "tasks create", true},
		{`{"name":"demo","source_fs":"source:","destination_fs":"dest:","unknown":true}`, "tasks create", false},
		{"name: demo\nsource_fs: 'source:'\ndestination_fs: 'dest:'\npriority: null\n", "tasks create", false},
		{"name: demo\nsource_fs: 'source:'\ndestination_fs: 'dest:'\npriority: bad\n", "tasks create", false},
		{"name: demo\nsource_fs: 'source:'\ndestination_fs: 'dest:'\npriority: 0\n", "tasks create", true},
		{"name: x\nname: y\n", "tasks create", false},
		{"priority: 1\n---\npriority: 2\n", "tasks create", false},
		{"allowed_users: []\nparams:\n  root: /data\n  dm_region: aliyun\n", "remotes update --remote-id remote-1", true},
		{"params:\n  port: 22\n", "remotes update --remote-id remote-1", false},
		{"params: null\n", "remotes update --remote-id remote-1", false},
		{"params:\n  password: '[REDACTED]'\n", "remotes update --remote-id remote-1", false},
	} {
		testContext.Run(scenario.command+scenario.content, func(testContext *testing.T) {
			file := filepath.Join(testContext.TempDir(), "request.yaml")
			if err := os.WriteFile(file, []byte(scenario.content), 0600); err != nil {
				testContext.Fatal(err)
			}
			args := append(strings.Fields(scenario.command), "--file", file, "--yes")
			_, err, calls := runBusiness(testContext, args, func(writer http.ResponseWriter, request *http.Request) {
				if strings.HasPrefix(scenario.command, "remotes") {
					var body record
					json.NewDecoder(request.Body).Decode(&body)
					if values, ok := body["allowed_users"].([]any); !ok || len(values) != 0 {
						testContext.Error("empty allow-list not preserved")
					}
					io.WriteString(writer, `{"remote":{"id":"remote-1"}}`)
				} else {
					io.WriteString(writer, `{"id":"task-1"}`)
				}
			})
			if scenario.valid && (err != nil || calls != 1) || !scenario.valid && (err == nil || code(err) != 2 || calls != 0) {
				testContext.Fatalf("error=%v calls=%d", err, calls)
			}
		})
	}
}

func TestWatchBoundsAndTerminalStates(testContext *testing.T) {
	for _, scenario := range []struct {
		args, status    string
		wantCode, calls int
	}{
		{"", "completed", 0, 1}, {"", "failed", 5, 1}, {"", "canceled", 5, 1},
		{"--interval 1ms", "running", 2, 0}, {"--timeout 0s", "running", 2, 0}, {"--timeout 25h", "running", 2, 0},
		{"--type insight", "running", 5, 1},
	} {
		testContext.Run(scenario.args+scenario.status, func(testContext *testing.T) {
			var calls atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				calls.Add(1)
				if request.URL.Path != "/api/tasks/task-1" {
					testContext.Error("watch queried another endpoint")
				}
				json.NewEncoder(writer).Encode(record{"id": "task-1", "task_type": "sync", "status": scenario.status})
			}))
			defer server.Close()
			var output bytes.Buffer
			app := application{store: remoteTestStore(testContext), http: environmentHTTP(testContext, server), out: &output}
			root := app.root()
			args := append([]string{"tasks", "watch", "--task-id", "task-1", "--token=fixture", "-o=ndjson"}, strings.Fields(scenario.args)...)
			root.SetArgs(args)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			err := root.ExecuteContext(ctx)
			if scenario.wantCode == 0 && err != nil || scenario.wantCode != 0 && (err == nil || code(err) != scenario.wantCode) || int(calls.Load()) != scenario.calls {
				testContext.Fatalf("error=%v calls=%d", err, calls.Load())
			}
		})
	}
}

func TestPageLimitAndNoAutomaticPagination(testContext *testing.T) {
	for _, body := range []string{`{"items":[{},{}],"has_more":true}`, `{"items":{},"total":20}`, `{}`, `null`} {
		output, err, calls := runBusiness(testContext, []string{"tasks", "list", "--size", "1"}, func(writer http.ResponseWriter, request *http.Request) {
			io.WriteString(writer, body)
		})
		if err == nil || code(err) != 6 || calls != 1 || output != "" {
			testContext.Fatalf("error=%v calls=%d output=%q", err, calls, output)
		}
	}
	query := url.Values{"cursor": {"a&b=../c"}}
	if withQuery("/api/test", query) != "/api/test?cursor=a%26b%3D..%2Fc" {
		testContext.Fatal("query not escaped")
	}
}
