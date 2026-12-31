package dmctl

import (
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/spf13/cobra"
)

func (app *application) shardCommands() *cobra.Command {
	group := commandGroup("shard", "查看任务分片、进度和日志，重试失败分片", "shards")
	detail := targetLeaf("detail", "查看分片详情及最近一次执行的错误", "shard-id", func(cmd *cobra.Command, resourceID string) error {
		if err := checkID(resourceID); err != nil {
			return err
		}
		query := url.Values{}
		shareQuery(cmd, query)
		result, err := app.request(cmd.Context(), http.MethodGet, withQuery("/api/shards/"+resourceID, query), nil)
		if err != nil {
			return err
		}
		object, ok := result.(map[string]any)
		if !ok || object["id"] != resourceID {
			return failure(6, "invalid_shard_response")
		}
		taskID, ok := object["task_id"].(string)
		if !ok || taskID == "" {
			return failure(6, "invalid_shard_response")
		}
		return app.emit(redact(result, false), "shard_details")
	})
	detail.Long = "查看指定分片的所属任务、状态、工作节点、当前或最近 attempt、持久化进度、时间和错误详情；不自动读取历史错误或完整路径清单。历史执行日志使用 task shard logs，并可指定 --attempt。需要 Server 支持 GET /api/shards/{id}，旧版 Server 不支持时不会退回全量枚举。"
	detail.Example = "  dmctl task shard detail --shard-id shard_123\n  dmctl task shard detail --shard-id shard_123 -o json"
	addShareFlag(detail)
	group.Long = "分片属于任务。使用 list --task-id <task-id> 按页查看指定任务的分片；其他操作通过 --shard-id 指定列表返回的唯一分片 ID，不需要再次传入任务 ID。批量进度使用重复的 --shard-id，只接受明确指定的分片，不自动枚举。"
	group.Example = "  dmctl task shard list --task-id task_123 --status failed\n  dmctl task shard detail --shard-id shard_123\n  dmctl task shard progress --shard-id shard_123\n  dmctl task shard logs --shard-id shard_123 --limit 50\n  dmctl task shard retry --shard-id shard_123 --yes"
	progress := targetLeaf("progress", "查看指定分片的进度", "shard-id", func(cmd *cobra.Command, resourceID string) error {
		if err := checkShardID(resourceID); err != nil {
			return err
		}
		value, err := app.read(cmd.Context(), resourceID)
		if err != nil {
			return err
		}
		return app.emit(value, "shard_progress", resourceID)
	})
	list := targetLeaf("list", "按页查看指定任务的分片", "task-id", func(cmd *cobra.Command, resourceID string) error {
		if err := checkID(resourceID); err != nil {
			return err
		}
		query, err := pageQuery(cmd)
		if err != nil {
			return err
		}
		shareQuery(cmd, query)
		for _, name := range []string{"path", "worker"} {
			if value, _ := cmd.Flags().GetString(name); value != "" {
				query.Set(name, value)
			}
		}
		statuses, _ := cmd.Flags().GetStringArray("status")
		for _, status := range statuses {
			query.Add("status", status)
		}
		return app.query(cmd, "/api/tasks/"+resourceID+"/shards", query, "shard_list")
	})
	addPageFlags(list)
	addShareFlag(list)
	list.Flags().StringArray("status", nil, "Shard status filter (repeatable)")
	list.Flags().String("path", "", "Path substring filter")
	list.Flags().String("worker", "", "工作节点 ID filter")
	logs := targetLeaf("logs", "查看分片日志，或将一次执行的日志导出到文件", "shard-id", func(cmd *cobra.Command, resourceID string) error {
		if err := checkID(resourceID); err != nil {
			return err
		}
		limit, _ := cmd.Flags().GetInt("limit")
		if limit < 1 || limit > 200 {
			return failure(2, "log_limit_must_be_1_to_200")
		}
		query := url.Values{"limit": {strconv.Itoa(limit)}}
		shareQuery(cmd, query)
		attempt, _ := cmd.Flags().GetString("attempt")
		cursor, _ := cmd.Flags().GetString("cursor")
		if cursor != "" && attempt == "" {
			return failure(2, "cursor_requires_attempt")
		}
		if attempt != "" {
			if err := checkID(attempt); err != nil {
				return err
			}
			query.Set("attempt_id", attempt)
		}
		if len(cursor) > 8192 {
			return failure(2, "invalid_cursor")
		}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		if cmd.Flags().Changed("export") {
			return app.exportShardLogs(cmd, resourceID, query)
		}
		if cmd.Flags().Changed("export-timeout") {
			return failure(2, "log_export_required")
		}
		result, err := app.request(cmd.Context(), http.MethodGet, withQuery("/api/shards/"+resourceID+"/logs", query), nil)
		if err != nil {
			return err
		}
		object, err := validateShardLogPage(result, limit, attempt)
		if err != nil {
			return err
		}
		if err := app.emit(redact(result, false)); err != nil {
			return err
		}
		state, _ := object["state"].(string)
		if object["expired"] == true || state != "" && state != "not_started" {
			return failure(5, "logs_unavailable_see_state")
		}
		return nil
	})
	logs.Long = "默认查看一个日志窗口，不自动翻页。使用 --export 文件名，从头读取指定分片同一次执行的所有可用日志并保存为文本；不指定 --attempt 时固定首次响应选择的最新执行。读取到日志末尾即结束，不持续跟踪新增内容。Agent 已截断或清理的内容无法恢复。"
	logs.Example = "  dmctl task shard logs --shard-id shard_123 --limit 100\n  dmctl task shard logs --shard-id shard_123 --export shard_123.log\n  dmctl task shard logs --shard-id shard_123 --attempt attempt_123 --export shard_123.log --export-timeout 10m"
	addShareFlag(logs)
	logs.Flags().Int("limit", 100, "Log lines per window (1-200)")
	logs.Flags().String("attempt", "", "Known attempt ID; omitted selects the server's latest attempt")
	logs.Flags().String("cursor", "", "Opaque next_cursor from a previous window of the same attempt")
	logs.Flags().String("export", "", "将同一次执行的全部可用日志保存为 UTF-8 文本，不覆盖已有文件；例如 --export shard_123.log；不能与 --cursor 同用")
	logs.Flags().Duration("export-timeout", 5*time.Minute, "日志导出的总时间上限，默认 5m、最长 24h；超时删除本次未完成的文件，例如 --export-timeout 10m")
	logs.MarkFlagFilename("export")
	retry := targetLeaf("retry", "重试指定的失败或中断分片", "shard-id", func(cmd *cobra.Command, resourceID string) error {
		if err := checkID(resourceID); err != nil {
			return err
		}
		return app.mutate(cmd, http.MethodPost, "/api/shards/"+resourceID+"/retry", nil)
	})
	addYes(retry)
	batch := &cobra.Command{Use: "progress-batch", Short: "读取 1–100 个明确指定的活动分片进度", ValidArgsFunction: cobra.NoFileCompletions, Args: func(cmd *cobra.Command, args []string) error {
		if len(args) != 0 {
			return failure(2, "invalid_arguments")
		}
		ids, _ := cmd.Flags().GetStringArray("shard-id")
		if len(ids) < 1 || len(ids) > 100 {
			return failure(2, "provide_1_to_100_shard_ids")
		}
		for _, id := range ids {
			if err := checkID(id); err != nil {
				return err
			}
		}
		return nil
	}, RunE: func(cmd *cobra.Command, args []string) error {
		ids, _ := cmd.Flags().GetStringArray("shard-id")
		result, err := app.request(cmd.Context(), http.MethodPost, "/api/shards/progress", record{"ids": ids})
		if err != nil {
			return err
		}
		return app.emit(result, "shard_progress")
	}}
	batch.Flags().StringArray("shard-id", nil, "必填：重复指定 1–100 个分片 ID，例如 --shard-id shard_1 --shard-id shard_2")
	batch.MarkFlagRequired("shard-id")
	batch.RegisterFlagCompletionFunc("shard-id", cobra.NoFileCompletions)
	group.AddCommand(list, detail, progress, logs, retry, batch)
	return group
}
