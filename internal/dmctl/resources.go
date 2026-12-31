package dmctl

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/spf13/cobra"
)

func checkWorkerID(id string) error {
	if id == "" || id == "." || id == ".." || !utf8.ValidString(id) || strings.ContainsRune(id, '\x00') {
		return failure(2, "invalid_resource_id")
	}
	return nil
}

func (app *application) resourceRead(name, description, route string, paged bool, tableColumns ...string) *cobra.Command {
	command := leaf(name, description, 0, func(cmd *cobra.Command, _ []string) error {
		var query url.Values
		if paged {
			var err error
			query, err = pageQuery(cmd)
			if err != nil {
				return err
			}
		}
		return app.query(cmd, route, query, tableColumns...)
	})
	if paged {
		addPageFlags(command)
	}
	return command
}

func (app *application) resourceGet(name, description, base, suffix, flag string, validateID func(string) error, tableColumns ...string) *cobra.Command {
	return targetLeaf(name, description, flag, func(cmd *cobra.Command, resourceID string) error {
		if err := validateID(resourceID); err != nil {
			return err
		}
		return app.query(cmd, base+"/"+url.PathEscape(resourceID)+suffix, nil, tableColumns...)
	})
}

func (app *application) resourceDelete(base, flag string, validateID func(string) error, tableColumns ...string) *cobra.Command {
	command := targetLeaf("delete", "删除明确指定的资源", flag, func(cmd *cobra.Command, resourceID string) error {
		if err := validateID(resourceID); err != nil {
			return err
		}
		columns := append([]string(nil), tableColumns...)
		if len(columns) > 0 {
			columns = append(columns, resourceID)
		}
		return app.mutate(cmd, http.MethodDelete, base+"/"+url.PathEscape(resourceID), nil, columns...)
	})
	addYes(command)
	return command
}

func (app *application) workerCommands() *cobra.Command {
	group := app.authenticatedGroup("workers", "查看工作节点，更新配置或启停调度", "worker")
	deleteWorker := app.resourceDelete("/api/workers", "worker-id", checkWorkerID, "worker_action", "delete")
	deleteWorker.Short = "删除掉线工作节点的注册记录"
	deleteWorker.Long = "仅删除明确指定的掉线工作节点的注册记录，在线工作节点不能删除。这不是卸载 Agent；Agent 恢复连接后可以重新注册。"
	group.AddCommand(app.resourceRead("list", "查询一次工作节点列表（接口不分页，响应上限 4 MiB）", "/api/workers", false,
		"worker_list"),
		app.resourceGet("detail", "查看指定工作节点", "/api/workers", "", "worker-id", checkWorkerID, "worker_details"),
		app.resourceGet("resources", "查看工作节点的 CPU、内存、磁盘和网络资源快照", "/api/workers", "/resources", "worker-id", checkWorkerID, "worker_resources"),
		deleteWorker)
	fields := []taskField{{"max-shards", "max_shards", "int"}, {"region", "region", "string"}, {"pool", "pool", "string"}}
	update := targetLeaf("update", "更新工作节点的分片上限、区域或资源池（需管理员或对应工作节点管理授权）", "worker-id", func(cmd *cobra.Command, resourceID string) error {
		if err := checkWorkerID(resourceID); err != nil {
			return err
		}
		body, err := payload(cmd, fields)
		if err != nil {
			return err
		}
		if len(body) == 0 {
			return failure(2, "worker_update_fields_required")
		}
		if value, present := body["pool"]; present {
			code, _ := value.(string)
			code, err = normalizePoolCode(code)
			if err != nil {
				return err
			}
			body["pool"] = code
		}
		return app.mutate(cmd, http.MethodPost, "/api/workers/"+url.PathEscape(resourceID)+"/scheduling", body, "worker_action", "update", resourceID)
	})
	addPayloadFlags(update, fields)
	addYes(update)
	group.AddCommand(update)
	for _, name := range []string{"enable", "disable"} {
		command := targetLeaf(name, "启用或禁用新分片调度", "worker-id", func(cmd *cobra.Command, resourceID string) error {
			if err := checkWorkerID(resourceID); err != nil {
				return err
			}
			return app.mutate(cmd, http.MethodPost, "/api/workers/"+url.PathEscape(resourceID)+"/scheduling", record{"disabled": name == "disable"}, "worker_action", name, resourceID)
		})
		addYes(command)
		group.AddCommand(command)
	}
	return group
}

func (app *application) regionCommands() *cobra.Command {
	group := app.authenticatedGroup("regions", "查看区域并管理自定义区域", "region")
	group.AddCommand(app.resourceRead("list", "查询一次区域列表（接口不分页，响应上限 4 MiB）", "/api/regions", false,
		"id", "code", "name", "built_in"), app.resourceDelete("/api/regions", "region-id", checkID))
	for _, name := range []string{"create", "update"} {
		fields := []taskField{{"name", "name", "string"}}
		if name == "create" {
			fields = append(fields, taskField{"code", "code", "string"})
		}
		command := leaf(name, "创建或重命名自定义区域（内置区域不可修改）", 0, func(cmd *cobra.Command, _ []string) error {
			body, err := payload(cmd, fields)
			if err != nil {
				return err
			}
			for _, field := range fields {
				value, ok := body[field.field].(string)
				if !ok || strings.TrimSpace(value) == "" {
					return failure(2, field.field+"_required")
				}
			}
			method, route := http.MethodPost, "/api/regions"
			if name == "update" {
				resourceID, _ := cmd.Flags().GetString("region-id")
				if err := checkID(resourceID); err != nil {
					return err
				}
				method, route = http.MethodPut, route+"/"+resourceID
			}
			return app.mutate(cmd, method, route, body)
		})
		if name == "update" {
			requireTargetFlag(command, "region-id")
		}
		addPayloadFlags(command, fields)
		addYes(command)
		group.AddCommand(command)
	}
	return group
}

func (app *application) remoteCommands() *cobra.Command {
	group := app.authenticatedGroup("remotes", "管理远端存储配置（凭据脱敏展示）", "remote")
	group.AddCommand(app.fsCommands())
	group.AddCommand(app.resourceRead("list", "按页查看远端存储列表", "/api/remotes", true, "id", "name", "type", "params.dm_region", "updated_at"),
		app.resourceGet("detail", "查看指定远端存储及同步状态；凭据脱敏展示", "/api/remotes", "", "remote-id", checkID, "remote_details"), app.resourceDelete("/api/remotes", "remote-id", checkID))
	for _, name := range []string{"create", "update", "confirm"} {
		command := leaf(name, "提交远端存储配置；传入的 params 会整体替换原参数", 0, func(cmd *cobra.Command, _ []string) error {
			body, err := remotePayload(cmd)
			if err != nil {
				return err
			}
			if len(body) == 0 {
				return failure(2, "remote_config_required")
			}
			if name != "update" {
				for _, key := range []string{"name", "type"} {
					value, ok := body[key].(string)
					if !ok || strings.TrimSpace(value) == "" {
						return failure(2, key+"_required")
					}
				}
			}
			method, route := http.MethodPost, "/api/remotes"
			if name == "update" {
				resourceID, _ := cmd.Flags().GetString("remote-id")
				if err := checkID(resourceID); err != nil {
					return err
				}
				method, route = http.MethodPut, route+"/"+resourceID
			} else if name == "confirm" {
				route += "/confirm"
			}
			return app.mutate(cmd, method, route, body)
		})
		if name == "update" {
			requireTargetFlag(command, "remote-id")
		}
		command.Flags().String("file", "", "JSON/YAML remote request; recommended for secret values, use mode 0600")
		command.Flags().String("name", "", "Remote name")
		command.Flags().String("type", "", "rclone backend type (e.g. local, s3, sftp)")
		command.Flags().StringArray("param", nil, "Backend param KEY=VALUE; repeatable; do not put secrets in argv")
		command.Flags().StringArray("mount", nil, "Mount point; repeatable")
		command.Flags().StringArray("allow-user", nil, "Allowed username; repeatable; an empty file array clears restrictions")
		addYes(command)
		group.AddCommand(command)
	}
	return group
}

func remotePayload(cmd *cobra.Command) (record, error) {
	file, _ := cmd.Flags().GetString("file")
	body := record{}
	for _, field := range []struct{ flag, key string }{{"name", "name"}, {"type", "type"}, {"mount", "mount_points"}, {"allow-user", "allowed_users"}} {
		if !cmd.Flags().Changed(field.flag) {
			continue
		}
		if field.flag == "name" || field.flag == "type" {
			body[field.key], _ = cmd.Flags().GetString(field.flag)
		} else {
			body[field.key], _ = cmd.Flags().GetStringArray(field.flag)
		}
	}
	if cmd.Flags().Changed("param") {
		params := map[string]string{}
		pairs, _ := cmd.Flags().GetStringArray("param")
		for _, pair := range pairs {
			key, value, found := strings.Cut(pair, "=")
			if !found || strings.TrimSpace(key) == "" {
				return nil, failure(2, "param_requires_key_equals_value")
			}
			if _, exists := params[key]; exists {
				return nil, failure(2, "duplicate_remote_param")
			}
			params[key] = value
		}
		body["params"] = params
	}
	if cmd.Flags().Changed("file") {
		if file == "" || len(body) > 0 {
			return nil, failure(2, "file_and_payload_flags_are_exclusive")
		}
		var err error
		body, err = readObject(cmd.Context(), file, fieldSet("name type params mount_points allowed_users"))
		if err != nil {
			return nil, err
		}
	}
	for _, value := range body {
		if value == nil {
			return nil, failure(2, "remote_fields_cannot_be_null")
		}
	}
	data, err := json.Marshal(body)
	var normalized map[string]any
	if err != nil || json.Unmarshal(data, &normalized) != nil {
		return nil, failure(2, "invalid_remote_field_types")
	}
	for field, value := range normalized {
		switch field {
		case "name", "type":
			if _, ok := value.(string); !ok {
				return nil, failure(2, "invalid_remote_field_types")
			}
		case "params":
			params, ok := value.(map[string]any)
			if !ok {
				return nil, failure(2, "invalid_remote_field_types")
			}
			for _, value := range params {
				text, ok := value.(string)
				if !ok {
					return nil, failure(2, "invalid_remote_field_types")
				}
				if text == "[REDACTED]" {
					return nil, failure(2, "redacted_remote_config_cannot_be_written")
				}
			}
		case "mount_points", "allowed_users":
			items, ok := value.([]any)
			if !ok {
				return nil, failure(2, "invalid_remote_field_types")
			}
			for _, item := range items {
				if _, ok := item.(string); !ok {
					return nil, failure(2, "invalid_remote_field_types")
				}
			}
		}
	}
	return body, nil
}

func (app *application) fsCommands() *cobra.Command {
	group := commandGroup("fs", "查看远端存储中的路径、目录和文件")
	group.Long = "在指定区域的工作节点上查询远端文件系统。通过 --fs 指定 remote:path 格式的路径，其中 remote 为远端存储名称，不是远端 ID。必须显式选择 --region；每次只查询指定路径，不递归遍历。"
	group.Example = "  dmctl remote fs stat --fs archive:data/ --region aliyun\n  dmctl remote fs list-dirs --fs archive: --region aliyun\n  dmctl remote fs list-files --fs archive:data/ --search .parquet --region aliyun"
	for _, name := range []string{"stat", "list-dirs", "list-files"} {
		description := map[string]string{"stat": "查看远端路径的属性和存在状态", "list-dirs": "列出指定远端路径下的目录，不递归遍历", "list-files": "列出指定远端路径下的文件，不递归遍历"}[name]
		command := targetLeaf(name, description, "fs", func(cmd *cobra.Command, remotePath string) error {
			region, _ := cmd.Flags().GetString("region")
			if strings.TrimSpace(region) == "" {
				return failure(2, "fs_and_region_required")
			}
			query := url.Values{"fs": {remotePath}, "region": {region}}
			for _, flag := range []string{"remote", "search"} {
				if value, _ := cmd.Flags().GetString(flag); value != "" {
					query.Set(flag, value)
				}
			}
			return app.query(cmd, "/api/fs/"+name, query, "fs_output", name)
		})
		command.Flags().String("region", "", "Required scheduling region")
		command.Flags().String("remote", "", "Subpath (when used, the positional fs must be a bare remote: root)")
		if name == "list-files" {
			command.Flags().String("search", "", "Server-side filename substring filter")
		}
		group.AddCommand(command)
	}
	return group
}
