package dmctl

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
)

// taskErrorsCommand pages through the task-level error history. It is read-only
// and accepts a share credential, like task detail and shard logs.
func (app *application) taskErrorsCommand() *cobra.Command {
	command := targetLeaf("errors", "按页查看任务级错误历史，可按分片过滤", "task-id", func(cmd *cobra.Command, resourceID string) error {
		if err := checkID(resourceID); err != nil {
			return err
		}
		query, err := pageQuery(cmd)
		if err != nil {
			return err
		}
		if shard, _ := cmd.Flags().GetString("shard-id"); shard != "" {
			if err := checkShardID(shard); err != nil {
				return err
			}
			query.Set("shard_id", shard)
		}
		shareQuery(cmd, query)
		return app.query(cmd, "/api/tasks/"+resourceID+"/errors", query, "task_errors")
	})
	command.Long = "按页展示任务历次执行中的错误事件，最新的在前。一条事件包含发生时间、分片、执行 ID、失败阶段和脱敏后的错误信息；使用 --shard-id 只看某个分片。分享凭据只读可用。要读取某次执行的完整日志，用返回的 attempt_id 调用 task shard logs。"
	command.Example = "  dmctl task errors --task-id task_123\n  dmctl task errors --task-id task_123 --shard-id shard_123 --page 1 --size 20"
	addPageFlags(command)
	command.Flags().String("shard-id", "", flagHelp["shard-id"])
	command.RegisterFlagCompletionFunc("shard-id", cobra.NoFileCompletions)
	addShareFlag(command)
	return command
}

func (app *application) taskFilterPathsCommand() *cobra.Command {
	command := targetLeaf("filter-paths", "按页查看任务保存的内联筛选路径", "task-id", func(cmd *cobra.Command, resourceID string) error {
		if err := checkID(resourceID); err != nil {
			return err
		}
		query, err := pageQuery(cmd)
		if err != nil {
			return err
		}
		shareQuery(cmd, query)
		return app.query(cmd, "/api/tasks/"+resourceID+"/filter-paths", query, "filter_paths")
	})
	command.Long = "每次读取一页任务保存的内联筛选路径，输出相对源根的路径。使用清单创建的任务可能返回空页，清单条目请查阅原始清单文件。分享凭据只读可用。"
	addPageFlags(command)
	addShareFlag(command)
	return command
}

// renderTaskErrorPage flattens the structured error payload into one readable
// message column; the raw JSON stays available through -o json.
func renderTaskErrorPage(result any) []byte {
	page, _ := result.(map[string]any)
	items, _ := page["items"].([]any)
	if len(items) == 0 {
		return renderEmptyTaskHistoryPage(page, "暂无错误记录")
	}
	rows := make([]any, 0, len(items))
	for _, item := range items {
		entry, _ := item.(map[string]any)
		row := make(map[string]any, len(entry)+1)
		for key, value := range entry {
			row[key] = value
		}
		row["message"] = errorSummary(entry["error"])
		rows = append(rows, row)
	}
	var buffer bytes.Buffer
	buffer.Write(renderTable(rows, "occurred_at", "shard_id", "attempt_id", "stage", "status", "message"))
	renderPageFooter(&buffer, page)
	return buffer.Bytes()
}

func renderEmptyTaskHistoryPage(page map[string]any, emptyMessage string) []byte {
	var buffer bytes.Buffer
	total, _ := strconv.ParseUint(cell(page["total"]), 10, 64)
	if total > 0 {
		emptyMessage = "当前页无数据，请检查页码"
	}
	fmt.Fprintln(&buffer, emptyMessage)
	renderPageFooter(&buffer, page)
	return buffer.Bytes()
}

func errorSummary(value any) string {
	object, _ := value.(map[string]any)
	for _, key := range []string{"user_message", "message", "technical_message", "code"} {
		if text, ok := object[key].(string); ok && strings.TrimSpace(text) != "" {
			return strings.TrimSpace(text)
		}
	}
	if text := cell(value); text != "" && text != "null" && text != "{}" {
		return text
	}
	return "-"
}

// renderFilterPathPage prints the paths in a single-column table sized to the
// longest path. renderTable would truncate them at a fixed width, which is
// exactly the part that identifies a path.
func renderFilterPathPage(result any) []byte {
	page, _ := result.(map[string]any)
	items, _ := page["items"].([]any)
	if len(items) == 0 {
		return renderEmptyTaskHistoryPage(page, "暂无路径")
	}
	title := fieldLabel("path")
	width := displayWidth(title)
	paths := make([]string, 0, len(items))
	for _, item := range items {
		path := tableCell("path", item)
		paths = append(paths, path)
		width = max(width, displayWidth(path))
	}
	var buffer bytes.Buffer
	border := "+" + strings.Repeat("-", width+2) + "+"
	fmt.Fprintln(&buffer, border)
	fmt.Fprintf(&buffer, "| %s%s |\n", title, strings.Repeat(" ", width-displayWidth(title)))
	for _, path := range paths {
		fmt.Fprintf(&buffer, "| %s%s |\n", path, strings.Repeat(" ", width-displayWidth(path)))
	}
	fmt.Fprintln(&buffer, border)
	renderPageFooter(&buffer, page)
	return buffer.Bytes()
}
