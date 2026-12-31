package dmctl

import (
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/spf13/cobra"
)

var poolCodePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

func checkPoolID(id string) error {
	if id == "builtin:default" {
		return nil
	}
	return checkID(id)
}

func checkMutablePoolID(id string) error {
	if id == "builtin:default" {
		return failure(2, "default 是内置资源池，不能修改或删除；builtin:default 仅用于 detail 查询")
	}
	return checkID(id)
}

func normalizePoolCode(value string) (string, error) {
	value = strings.ToLower(strings.TrimSpace(value))
	if !poolCodePattern.MatchString(value) {
		return "", failure(2, "资源池编码需以字母或数字开头，仅包含小写字母、数字、点、下划线和短横线，最长 64 位")
	}
	return value, nil
}

func (app *application) poolCommands() *cobra.Command {
	group := app.authenticatedGroup("pools", "管理资源池及成员、工作节点分配（仅管理员）", "pool")
	list := leaf("list", "按页查看资源池及成员、工作节点数量（仅管理员）", 0, func(cmd *cobra.Command, _ []string) error {
		query, err := pageQuery(cmd)
		if err != nil {
			return err
		}
		result, err := app.request(cmd.Context(), http.MethodGet, withQuery("/api/pools", query), nil)
		if err != nil {
			return err
		}
		page, ok := result.(map[string]any)
		items, isList := page["items"].([]any)
		size, _ := cmd.Flags().GetInt("size")
		total, isTotal := page["total"].(json.Number)
		count, countErr := total.Int64()
		if !ok || !isList || page["page"] != json.Number(query.Get("page")) || page["size"] != json.Number(query.Get("size")) || len(items) > size || !isTotal || countErr != nil || count < int64(len(items)) {
			return failure(6, "资源池分页响应无效；请确认 Server 已支持资源池分页接口")
		}
		return app.emit(result, "pool_list")
	})
	addPageFlags(list)
	remove := app.resourceDelete("/api/pools", "pool-id", checkMutablePoolID, "pool_action", "delete")
	remove.Short = "删除没有成员和工作节点的专属资源池（仅管理员）"
	group.AddCommand(list,
		app.resourceGet("detail", "查看资源池成员和工作节点明细（仅管理员）", "/api/pools", "", "pool-id", checkPoolID, "pool_details"),
		remove)
	for _, name := range []string{"create", "update"} {
		fields := []taskField{{"name", "name", "string"}}
		if name == "create" {
			fields = append(fields, taskField{"code", "code", "string"})
		}
		command := leaf(name, map[string]string{"create": "创建专属资源池（仅管理员）", "update": "重命名专属资源池；编码不可修改（仅管理员）"}[name], 0, func(cmd *cobra.Command, _ []string) error {
			body, err := payload(cmd, fields)
			if err != nil {
				return err
			}
			label, _ := body["name"].(string)
			label = strings.TrimSpace(label)
			if label == "" || !utf8.ValidString(label) || utf8.RuneCountInString(label) > 64 {
				return failure(2, "资源池名称不能为空，且最长 64 个字符")
			}
			body["name"] = label
			method, route := http.MethodPost, "/api/pools"
			if name == "create" {
				code, _ := body["code"].(string)
				code, err = normalizePoolCode(code)
				if err != nil {
					return err
				}
				if code == "default" {
					return failure(2, "default 是内置资源池，不能创建或修改")
				}
				body["code"] = code
			} else {
				id, _ := cmd.Flags().GetString("pool-id")
				if err := checkMutablePoolID(id); err != nil {
					return err
				}
				method, route = http.MethodPut, route+"/"+url.PathEscape(id)
			}
			return app.mutate(cmd, method, route, body, "pool_action", name)
		})
		if name == "update" {
			requireTargetFlag(command, "pool-id")
		}
		addPayloadFlags(command, fields)
		addYes(command)
		group.AddCommand(command)
	}
	for _, name := range []string{"members", "workers"} {
		flag, key := "member", "usernames"
		description := "替换资源池的全部成员；未列出的成员会被移出（仅管理员）"
		if name == "workers" {
			flag, key = "worker-id", "worker_ids"
			description = "替换资源池的全部工作节点；未列出的原工作节点回到 default（仅管理员）"
		}
		command := targetLeaf(name, description, "pool-id", func(cmd *cobra.Command, id string) error {
			if err := checkMutablePoolID(id); err != nil {
				return err
			}
			values, _ := cmd.Flags().GetStringArray(flag)
			clear, _ := cmd.Flags().GetBool("clear")
			if clear && cmd.Flags().Changed(flag) || !clear && len(values) == 0 {
				return failure(2, "请提供要保留的完整列表，或仅使用 --clear 清空；两者不能混用")
			}
			normalized := make([]string, 0, len(values))
			seen := make(map[string]bool)
			for _, value := range values {
				value = strings.TrimSpace(value)
				if name == "members" {
					value = strings.ToLower(value)
					if value == "" || len(value) > 128 || !utf8.ValidString(value) || strings.ContainsAny(value, "\r\n\x00") {
						return failure(2, "成员必须为实际用户名，不能为空且最长 128 字节")
					}
				} else if err := checkWorkerID(value); err != nil {
					return err
				}
				if !seen[value] {
					normalized = append(normalized, value)
					seen[value] = true
				}
			}
			return app.mutate(cmd, http.MethodPut, "/api/pools/"+url.PathEscape(id)+"/"+name, record{key: normalized}, "pool_action", name)
		})
		command.Flags().StringArray(flag, nil, map[string]string{"members": "要保留的完整成员列表，使用真实用户名；可重复，例如 --member xxxx --member yyyy；不是追加", "workers": "要保留的完整工作节点 ID 列表；可重复，未列出的原工作节点回到 default，列出的工作节点会从其他池移入；不是追加"}[name])
		command.Flags().Bool("clear", false, map[string]string{"members": "移出该资源池的全部成员，不能与 --member 混用", "workers": "将该资源池的全部工作节点移回 default，不能与 --worker-id 混用"}[name])
		addYes(command)
		group.AddCommand(command)
	}
	return group
}
