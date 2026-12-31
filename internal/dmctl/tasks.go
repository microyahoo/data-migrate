package dmctl

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/spf13/cobra"
)

func taskTypeValid(kind string) bool {
	return kind == "sync" || kind == "landing" || kind == "warmup" || kind == "insight"
}

func addTaskType(cmd *cobra.Command, defaultValue string) {
	cmd.Flags().String("type", defaultValue, "Task type: sync, landing, warmup, insight")
	cmd.RegisterFlagCompletionFunc("type", cobra.FixedCompletions([]string{"sync", "landing", "warmup", "insight"}, cobra.ShellCompDirectiveNoFileComp))
}

func (app *application) taskCommands() *cobra.Command {
	group := app.authenticatedGroup("tasks", "管理 DataFlux 任务", "task")
	list := leaf("list", "按页查看任务列表", 0, func(cmd *cobra.Command, _ []string) error {
		query, err := pageQuery(cmd)
		if err != nil {
			return err
		}
		kind, _ := cmd.Flags().GetString("type")
		if kind != "" && !taskTypeValid(kind) {
			return failure(2, "invalid_task_type")
		}
		if kind != "" {
			query.Set("task_type", kind)
		}
		for _, name := range strings.Fields("status priority owner scope flag source-region dest-region") {
			values, _ := cmd.Flags().GetStringArray(name)
			if name == "owner" {
				values, err = normalizeTaskOwners(values)
				if err != nil {
					return err
				}
			}
			for _, value := range values {
				query.Add(strings.ReplaceAll(name, "-", "_"), value)
			}
		}
		for _, name := range strings.Fields("q time-field time-from time-to") {
			value, _ := cmd.Flags().GetString(name)
			if value != "" {
				query.Set(strings.ReplaceAll(name, "-", "_"), value)
			}
		}
		if field := query.Get("time_field"); field != "" && field != "created" && field != "finished" {
			return failure(2, "invalid_time_field")
		}
		if query.Get("time_field") == "" && (query.Get("time_from") != "" || query.Get("time_to") != "") {
			query.Set("time_field", "created")
		}
		mine, _ := cmd.Flags().GetBool("mine")
		if mine {
			query.Set("mine", "true")
		}
		return app.listTaskPage(cmd, query)
	})
	addPageFlags(list)
	addTaskType(list, "")
	for _, name := range strings.Fields("status priority owner scope flag source-region dest-region") {
		list.Flags().StringArray(name, nil, taskFilterHelp[name])
	}
	for _, name := range strings.Fields("q time-from time-to") {
		list.Flags().String(name, "", flagHelp[name])
	}
	list.Flags().String("time-field", "", "Time filter field: created (default when a bound is supplied) or finished")
	list.RegisterFlagCompletionFunc("time-field", cobra.FixedCompletions([]string{"created", "finished"}, cobra.ShellCompDirectiveNoFileComp))
	list.Flags().Bool("mine", false, "Only tasks owned by the current identity")
	list.Long = "按页展示任务 ID、任务名、任务类型、状态、创建人和进度。长名称换行，不截断；更多字段请使用 task detail --task-id <task-id>。JSON/YAML 保留完整接口响应。"
	detail := targetLeaf("detail", "查看任务完整详情、创建配置和最新执行信息", "task-id", func(cmd *cobra.Command, resourceID string) error {
		result, err := app.getTask(cmd.Context(), cmd, resourceID)
		if err != nil {
			return err
		}
		return app.emit(redact(result, false), "task_details")
	})
	detail.Long = "查看指定任务的基本信息、数据源与传输范围、创建配置、调度设置、进度、最新执行和任务级错误。分片错误使用 task shard detail 查看。跨执行的错误历史使用 task errors，内联筛选路径通过 task filter-paths 按页查询。"
	detail.Example = "  dmctl task detail --task-id task_123\n  dmctl task detail --task-id task_123 -o json\n  dmctl task shard list --task-id task_123 --status failed"
	addTaskType(detail, "")
	addShareFlag(detail)
	detail.Flags().Bool("with-times", true, flagHelp["with-times"])
	group.AddCommand(list, detail, app.shardCommands(), app.watchTaskCommand(), app.createTaskCommand(), app.taskErrorsCommand(), app.taskFilterPathsCommand())
	for _, item := range []struct{ name, method, suffix, description string }{
		{"stop", http.MethodPost, "/stop", "请求停止任务（异步执行）"},
		{"rerun", http.MethodPost, "/scan", "重新执行同一个任务（保留 ID）；清单任务也会重跑已成功分片"},
		{"delete", http.MethodDelete, "", "删除指定任务（可能异步执行）"},
		{"share", http.MethodPost, "/share", "更新并显示任务分享凭据"},
	} {
		command := targetLeaf(item.name, item.description, "task-id", func(cmd *cobra.Command, resourceID string) error {
			if err := checkID(resourceID); err != nil {
				return err
			}
			return app.mutate(cmd, item.method, "/api/tasks/"+resourceID+item.suffix, nil)
		})
		addYes(command)
		group.AddCommand(command)
	}
	visibility := targetLeaf("visibility", "修改任务可见性（仅创建人可操作）", "task-id", func(cmd *cobra.Command, resourceID string) error {
		if err := checkID(resourceID); err != nil {
			return err
		}
		if !cmd.Flags().Changed("public") {
			return failure(2, "public_flag_required")
		}
		public, _ := cmd.Flags().GetBool("public")
		return app.mutate(cmd, http.MethodPut, "/api/tasks/"+resourceID+"/visibility", record{"is_public": public})
	})
	visibility.Long = "修改指定任务的公开状态，仅创建人可操作。必须显式指定 --public=true（公开）或 --public=false（取消公开）；公开后其他已登录用户可只读查看。取消公开不会撤销已有分享链接，分享凭据仍由 share 命令独立管理。"
	visibility.Example = "  dmctl task visibility --task-id task_123 --public=true --yes\n  dmctl task visibility --task-id task_123 --public=false --yes"
	visibility.Flags().Bool("public", false, "是否公开任务，必须显式指定 true 或 false")
	addYes(visibility)
	group.AddCommand(visibility)
	share, _, _ := group.Find([]string{"share"})
	share.Short = "创建新的只读分享链接；旧链接立即失效，非所有者登录后可只读访问"
	share.Aliases = []string{"share-link"}
	share.Example = "  dmctl task share --task-id task_123 --yes"
	return group
}

func (app *application) getTask(ctx context.Context, cmd *cobra.Command, id string) (any, error) {
	route, kind, err := taskRequest(cmd, id)
	if err != nil {
		return nil, err
	}
	selected, err := app.selectAuthorization(ctx)
	if err != nil {
		return nil, err
	}
	result, err := selected.request(ctx, http.MethodGet, route, nil)
	if err != nil {
		return nil, err
	}
	result, err = validateTaskResponse(result, id, kind)
	if err != nil {
		return nil, err
	}
	if err := app.completeTaskTimes(ctx, selected, cmd, result.(map[string]any)); err != nil {
		return nil, err
	}
	return result, nil
}

func taskRequest(cmd *cobra.Command, id string) (string, string, error) {
	if err := checkID(id); err != nil {
		return "", "", err
	}
	kind, _ := cmd.Flags().GetString("type")
	if kind != "" && !taskTypeValid(kind) {
		return "", "", failure(2, "invalid_task_type")
	}
	query := url.Values{}
	shareQuery(cmd, query)
	return withQuery("/api/tasks/"+id, query), kind, nil
}

func validateTaskResponse(result any, id, kind string) (any, error) {
	object, ok := result.(map[string]any)
	if !ok || object["id"] != id {
		return nil, failure(6, "invalid_task_response")
	}
	actual, _ := object["task_type"].(string)
	if actual == "" {
		actual = "sync"
	}
	if kind != "" && actual != kind {
		return nil, failure(5, "task_type_mismatch")
	}
	return result, nil
}

func (app *application) watchTaskCommand() *cobra.Command {
	command := targetLeaf("watch", "持续观察指定任务，直到任务结束或超时", "task-id", func(cmd *cobra.Command, resourceID string) error {
		interval, _ := cmd.Flags().GetDuration("interval")
		timeout, _ := cmd.Flags().GetDuration("timeout")
		if interval < 2*time.Second || interval > time.Hour || timeout <= 0 || timeout > 24*time.Hour {
			return failure(2, "invalid_watch_duration")
		}
		route, kind, err := taskRequest(cmd, resourceID)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
		defer cancel()
		selected, err := app.selectAuthorization(ctx)
		if err != nil {
			if ctx.Err() != nil && cmd.Context().Err() == nil {
				return failure(7, "watch_timeout")
			}
			return err
		}
		for {
			result, err := selected.request(ctx, http.MethodGet, route, nil)
			if ctx.Err() != nil && cmd.Context().Err() == nil {
				return failure(7, "watch_timeout")
			}
			if err != nil {
				return err
			}
			result, err = validateTaskResponse(result, resourceID, kind)
			if err != nil {
				return err
			}
			object := result.(map[string]any)
			status, _ := object["status"].(string)
			if !fieldSet("pending importing running canceling deleting completed failed canceled")[status] {
				return failure(6, "invalid_task_status")
			}
			if err := app.completeTaskTimes(ctx, selected, cmd, object); err != nil {
				if ctx.Err() != nil && cmd.Context().Err() == nil {
					return failure(7, "watch_timeout")
				}
				return err
			}
			if err := app.emit(redact(result, false), "task_details"); err != nil {
				return err
			}
			switch status {
			case "completed":
				return nil
			case "failed", "canceled":
				return failure(5, "task_status_"+status)
			}
			timer := time.NewTimer(interval)
			select {
			case <-ctx.Done():
				timer.Stop()
				if cmd.Context().Err() != nil {
					return cmd.Context().Err()
				}
				return failure(7, "watch_timeout")
			case <-timer.C:
			}
		}
	})
	addTaskType(command, "")
	addShareFlag(command)
	command.Flags().Bool("with-times", true, flagHelp["with-times"])
	command.Flags().Duration("interval", 5*time.Second, "Polling interval (2s-1h)")
	command.Flags().Duration("timeout", 10*time.Minute, "Finite total duration (at most 24h)")
	return command
}

type taskField struct {
	flag, field, kind string
}

var taskCreateFields = []taskField{
	{"name", "name", "string"}, {"source", "source_fs", "string"}, {"destination", "destination_fs", "string"},
	{"bw-limit", "bw_limit", "string"}, {"conflict-policy", "conflict_policy", "string"},
	{"filter-type", "filter_type", "string"}, {"schedule", "schedule", "string"},
	{"transfers", "transfers", "int"}, {"checkers", "checkers", "int"}, {"multi-thread-streams", "multi_thread_streams", "int"},
	{"dirs-per-shard", "dirs_per_shard", "int"}, {"files-per-shard", "files_per_shard", "int"}, {"delay-hours", "delay_hours", "int"},
	{"min-age-days", "min_age_days", "int"}, {"priority", "priority", "int"}, {"max-shards-per-worker", "max_shards_per_worker", "int"},
	{"dry-run", "dry_run", "bool"}, {"feishu-notify", "feishu_notify", "bool"}, {"public", "is_public", "bool"}, {"links", "links", "bool"},
	{"list-first-copy", "list_first_copy", "bool"}, {"diff-precheck", "diff_precheck", "bool"},
	{"path", "filter_paths", "array"}, {"worker", "pinned_workers", "array"},
}

func addPayloadFlags(cmd *cobra.Command, fields []taskField) {
	for _, field := range fields {
		switch field.kind {
		case "string":
			cmd.Flags().String(field.flag, "", flagHelp[field.flag])
		case "int":
			cmd.Flags().Int(field.flag, 0, flagHelp[field.flag])
		case "bool":
			cmd.Flags().Bool(field.flag, false, flagHelp[field.flag])
		case "array":
			cmd.Flags().StringArray(field.flag, nil, flagHelp[field.flag])
		}
	}
	cmd.Flags().String("file", "", "Read a JSON/YAML request object (at most 1 MiB); cannot mix with payload flags")
}

func payload(cmd *cobra.Command, fields []taskField) (record, error) {
	body := record{}
	allowed := map[string]bool{}
	for _, field := range fields {
		allowed[field.field] = true
		if !cmd.Flags().Changed(field.flag) {
			continue
		}
		switch field.kind {
		case "string":
			body[field.field], _ = cmd.Flags().GetString(field.flag)
		case "int":
			body[field.field], _ = cmd.Flags().GetInt(field.flag)
		case "bool":
			body[field.field], _ = cmd.Flags().GetBool(field.flag)
		case "array":
			body[field.field], _ = cmd.Flags().GetStringArray(field.flag)
		}
	}
	file, _ := cmd.Flags().GetString("file")
	if cmd.Flags().Changed("file") {
		if file == "" || len(body) != 0 {
			return nil, failure(2, "file_and_payload_flags_are_exclusive")
		}
		var err error
		body, err = readObject(cmd.Context(), file, allowed)
		if err != nil {
			return nil, err
		}
	}
	return body, validatePayload(body, fields)
}

func validatePayload(body record, fields []taskField) error {
	for _, field := range fields {
		value, exists := body[field.field]
		if !exists {
			continue
		}
		data, err := json.Marshal(value)
		if err != nil || value == nil {
			return failure(2, "invalid_field_"+field.field)
		}
		switch field.kind {
		case "string":
			var text string
			err = json.Unmarshal(data, &text)
			if field.field == "filter_type" && text != "all" && text != "file_list" && text != "dir_list" {
				return failure(2, "invalid_filter_type")
			}
		case "bool":
			var boolean bool
			err = json.Unmarshal(data, &boolean)
		case "int":
			var number int64
			err = json.Unmarshal(data, &number)
			maximum := int64(1000000000)
			switch field.field {
			case "transfers":
				maximum = 64
			case "checkers":
				maximum = 256
			case "delay_hours":
				maximum = 168
			case "max_shards_per_worker":
				maximum = 100000
			}
			if number > maximum || number < 0 && field.field != "priority" {
				return failure(2, "invalid_field_"+field.field)
			}
		case "array":
			var values []string
			err = json.Unmarshal(data, &values)
			if len(values) > 1000 {
				return failure(2, "too_many_values_"+field.field)
			}
		}
		if err != nil {
			return failure(2, "invalid_field_"+field.field)
		}
	}
	return nil
}

func (app *application) createTaskCommand() *cobra.Command {
	command := leaf("create", "创建同步、落盘、预热或洞察任务", 0, func(cmd *cobra.Command, _ []string) error {
		kind, _ := cmd.Flags().GetString("type")
		if !taskTypeValid(kind) {
			return failure(2, "invalid_task_type")
		}
		body, err := payload(cmd, taskCreateFields)
		if err != nil {
			return err
		}
		interactive, _ := cmd.Flags().GetBool("interactive")
		yes, _ := cmd.Flags().GetBool("yes")
		if interactive && (len(body) > 0 || yes) {
			return failure(2, "interactive_and_payload_flags_are_exclusive")
		}
		if interactive || len(body) == 0 && !yes {
			for _, entry := range []struct{ key, prompt string }{{"name", "任务名称: "}, {"source_fs", "源端路径 (remote:path): "}, {"destination_fs", "目标端路径 (remote:path): "}} {
				if kind == "insight" && entry.key == "destination_fs" {
					continue
				}
				answer, err := app.prompt(cmd.Context(), entry.prompt, false)
				if err != nil {
					return err
				}
				body[entry.key] = answer
			}
		}
		// Parse the manifest first: it decides filter_type and manifest mode,
		// and validates the request itself once those are set. Validating the
		// bare body first would reject `--filter-type file_list` plus a
		// manifest, which is a legitimate pair.
		manifest, err := prepareTaskManifest(cmd, kind, body)
		if err != nil {
			return err
		}
		if manifest != nil {
			defer manifest.close()
			return app.createTaskWithManifest(cmd, kind, body, manifest)
		}
		if err := validateTaskCreation(kind, body); err != nil {
			return err
		}
		if !yes && app.errOut != nil {
			kindLabel := map[string]string{"sync": "同步", "landing": "落盘", "warmup": "预热", "insight": "洞察"}[kind]
			fmt.Fprintf(app.errOut, "创建%s任务：名称=%s 源端=%s 目标端=%s\n", kindLabel, cell(body["name"]), cell(body["source_fs"]), cell(body["destination_fs"]))
		}
		return app.mutate(cmd, http.MethodPost, "/api/tasks/"+kind, body)
	})
	addTaskType(command, "sync")
	addPayloadFlags(command, taskCreateFields)
	addYes(command)
	command.Flags().Bool("interactive", false, "Prompt for the task's required fields")
	command.Flags().String("manifest-file", "", flagHelp["manifest-file"])
	command.Flags().String("manifest-source", "", flagHelp["manifest-source"])
	command.Flags().String("list-type", "", flagHelp["list-type"])
	command.RegisterFlagCompletionFunc("list-type", cobra.FixedCompletions([]string{"file", "dir"}, cobra.ShellCompDirectiveNoFileComp))
	command.Flags().String("region", "", flagHelp["region"])
	command.Flags().Duration("timeout", 10*time.Minute, flagHelp["timeout"])
	command.Long = "创建新任务。仅提交显式设置的参数，其余参数使用服务端默认值。同步和预热需要名称、源端和目标端；归档需要名称和源端，目标端可省略（使用源端区域的默认归档目标端）；洞察需要名称与数据源。dmctl 不提供修改已有任务配置或复制任务的命令。"
	command.Example = "  dmctl task create --name '每日同步' --source 'src:data/' --destination 'dst:backup/' --yes\n  dmctl task create --type insight --name '数据洞察' --source 'src:data/' --yes\n  dmctl task create --name '指定目录' --source 'src:' --destination 'dst:' --filter-type dir_list --path data/a/ --path data/b/ --yes\n  dmctl task create --file task.yaml --yes"
	command.Long += " 本地或远端清单分别通过 --manifest-file 或 --manifest-source 指定，并提供 --list-type file|dir；自动设置清单模式，只确认一次。任务创建与清单提交是分步请求，上传失败会输出已创建任务 ID，不自动重建或删除。CLI 不提供独立清单上传命令。"
	command.Example += "\n  dmctl task create --name '清单同步' --source 'src:data/' --destination 'dst:backup/' --manifest-file paths.txt --list-type file --yes\n  dmctl task create --file task.yaml --manifest-source 'store:paths.txt' --list-type dir --region aliyun --yes"
	return command
}

// positiveHours reports whether a numeric payload field is set to a positive
// number of hours. Fields arrive as int from flags and as float64 from
// JSON/YAML input; validatePayload has already rejected non-integral values.
func positiveHours(value any) bool {
	switch number := value.(type) {
	case int:
		return number > 0
	case int64:
		return number > 0
	case float64:
		return number > 0
	case json.Number:
		hours, err := number.Int64()
		return err == nil && hours > 0
	}
	return false
}

func validateTaskCreation(kind string, body record) error {
	for _, key := range []string{"name", "source_fs", "destination_fs"} {
		if kind == "insight" && key == "destination_fs" {
			continue
		}
		// A landing task may omit destination_fs: the server resolves the
		// source region's default landing target. An explicitly empty value is
		// treated the same as omitted; other task types still require it.
		if kind == "landing" && key == "destination_fs" {
			if value, ok := body[key]; !ok || value == "" || value == nil {
				continue
			}
		}
		value, ok := body[key].(string)
		if !ok || strings.TrimSpace(value) == "" {
			return failure(2, key+"_required")
		}
		if key == "name" {
			if err := model.ValidateTaskNameLength(value); err != nil {
				return failure(2, err.Error())
			}
		}
	}
	unsupported := map[string]bool{}
	if kind != "sync" && kind != "landing" {
		unsupported["is_public"] = true
	}
	if kind == "insight" {
		for key := range fieldSet("destination_fs dry_run multi_thread_streams conflict_policy files_per_shard min_age_days links list_first_copy diff_precheck") {
			unsupported[key] = true
		}
	}
	for key := range body {
		if unsupported[key] {
			return failure(2, "field_not_supported_for_"+kind+"_"+key)
		}
	}
	if schedule, _ := body["schedule"].(string); strings.TrimSpace(schedule) != "" && positiveHours(body["delay_hours"]) {
		return failure(2, "schedule_and_delay_hours_are_exclusive")
	}
	if body["manifest_mode"] == true {
		filterType, _ := body["filter_type"].(string)
		if body["list_first_copy"] != true && (kind != "sync" && kind != "landing" || filterType != "file_list" && filterType != "dir_list") {
			return failure(2, "manifest_requires_sync_or_landing_with_file_list_or_dir_list")
		}
		if body["list_first_copy"] == true && kind != "sync" {
			return failure(2, "list_first_copy_requires_sync")
		}
		if paths, present := body["filter_paths"]; present {
			encoded, _ := json.Marshal(paths)
			var values []string
			if json.Unmarshal(encoded, &values) != nil || len(values) > 0 {
				return failure(2, "manifest_cannot_include_inline_paths")
			}
		}
		return nil
	}
	// Without a manifest the filter type decides what gets copied, but the
	// server's scan dispatch resolves filter_type and filter_paths separately,
	// so these combinations read as one thing and run as another:
	//   - all + --path: recorded as a whole-tree sync, yet the scan walks
	//     filter_paths as a directory list, so only those subtrees are copied
	//     (and paths naming files copy nothing).
	//   - file_list without --path: the file-list branch needs a non-empty
	//     list, so the scan auto-derives top-level directories and copies the
	//     whole tree.
	//   - paths without a type: stored as all and executed as that same
	//     directory walk.
	filterType, _ := body["filter_type"].(string)
	switch paths := countFilterPaths(body); {
	case filterType == "all" && paths > 0:
		return failure(2, "filter_type_all_cannot_include_paths")
	case filterType == "file_list" && paths == 0:
		return failure(2, "file_list_requires_paths")
	case filterType == "" && paths > 0:
		// Without an explicit type the server records "all" yet walks the
		// paths as a directory list, so the task lies about its scope.
		return failure(2, "filter_type_required_with_paths")
	}
	return nil
}

// countFilterPaths counts non-empty inline paths regardless of whether they
// arrived as flag values ([]string) or from --file (decoded JSON/YAML).
func countFilterPaths(body record) int {
	paths, present := body["filter_paths"]
	if !present {
		return 0
	}
	encoded, err := json.Marshal(paths)
	if err != nil {
		return 0
	}
	var values []string
	if json.Unmarshal(encoded, &values) != nil {
		return 0
	}
	count := 0
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			count++
		}
	}
	return count
}
