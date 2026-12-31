package dmctl

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

func validateShardLogPage(result any, limit int, attempt string) (map[string]any, error) {
	object, ok := result.(map[string]any)
	items, isList := object["items"].([]any)
	if !ok || !isList || len(items) > limit {
		return nil, failure(6, "invalid_logs_response")
	}
	for _, field := range []string{"has_more", "truncated", "expired"} {
		if _, ok := object[field].(bool); !ok {
			return nil, failure(6, "invalid_logs_response")
		}
	}
	if state, exists := object["state"]; exists {
		if _, ok := state.(string); !ok {
			return nil, failure(6, "invalid_logs_response")
		}
	}
	if attempt != "" && object["attempt_id"] != attempt {
		return nil, failure(6, "log_attempt_mismatch")
	}
	return object, nil
}

func (app *application) exportShardLogs(cmd *cobra.Command, shardID string, query url.Values) (err error) {
	destination, _ := cmd.Flags().GetString("export")
	timeout, _ := cmd.Flags().GetDuration("export-timeout")
	if strings.TrimSpace(destination) == "" || cmd.Flags().Changed("cursor") || timeout <= 0 || timeout > 24*time.Hour {
		return failure(2, "invalid_log_export_options")
	}
	ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
	defer cancel()
	defer func() {
		if err != nil && ctx.Err() != nil {
			if cmd.Context().Err() != nil {
				err = cmd.Context().Err()
			} else {
				err = failure(7, "log_export_timeout")
			}
		}
	}()
	file, err := os.OpenFile(destination, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		if os.IsExist(err) {
			return failure(6, "log_export_file_exists")
		}
		return failure(6, "log_export_write_failed")
	}
	keepFile := false
	defer func() {
		file.Close()
		if !keepFile {
			os.Remove(destination)
		}
	}()
	selected, err := app.selectAuthorization(ctx)
	if err != nil {
		return err
	}
	limit, _ := strconv.Atoi(query.Get("limit"))
	attempt := query.Get("attempt_id")
	seenCursors := map[string]bool{"": true}
	lines, truncated := 0, false
	retryDelay := 500 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		result, err := selected.request(ctx, http.MethodGet, withQuery("/api/shards/"+shardID+"/logs", query), nil)
		if err != nil {
			return err
		}
		page, err := validateShardLogPage(result, limit, attempt)
		if err != nil {
			return err
		}
		state, _ := page["state"].(string)
		if page["expired"] == true || state != "" && state != "rate_limited" {
			return failure(5, "logs_unavailable_see_state")
		}
		if attempt == "" {
			attempt, _ = page["attempt_id"].(string)
			if attempt == "" || checkID(attempt) != nil {
				return failure(6, "invalid_logs_response")
			}
			query.Set("attempt_id", attempt)
		}
		if state == "rate_limited" {
			timer := time.NewTimer(retryDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			retryDelay = min(retryDelay*2, 2*time.Second)
			continue
		}
		retryDelay = 500 * time.Millisecond
		truncated = truncated || page["truncated"] == true
		for _, value := range page["items"].([]any) {
			item, ok := value.(map[string]any)
			if !ok {
				return failure(6, "invalid_logs_response")
			}
			fields := make([]string, 4)
			for index, key := range []string{"occurred_at", "level", "stage", "message"} {
				if _, exists := item[key]; !exists && key == "stage" {
					continue
				}
				fields[index], ok = item[key].(string)
				if !ok {
					return failure(6, "invalid_logs_response")
				}
			}
			stage := ""
			if fields[2] != "" {
				stage = " [" + fields[2] + "]"
			}
			if _, err := fmt.Fprintf(file, "%s [%s]%s %s\n", fields[0], fields[1], stage, fields[3]); err != nil {
				return failure(6, "log_export_write_failed")
			}
			lines++
		}
		if page["has_more"] == false {
			break
		}
		cursor, _ := page["next_cursor"].(string)
		if cursor == "" || len(cursor) > 8192 || seenCursors[cursor] {
			return failure(6, "invalid_log_cursor")
		}
		seenCursors[cursor] = true
		query.Set("cursor", cursor)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return failure(6, "log_export_write_failed")
	}
	keepFile = true
	if app.format != "table" && app.format != "" {
		return app.emit(record{"file": destination, "shard_id": shardID, "attempt_id": attempt, "lines": lines, "truncated": truncated})
	}
	message := fmt.Sprintf("✓ 已导出 %d 条日志到 %s\n", lines, destination)
	if truncated {
		message += "提示：Agent 日志已截断，文件仅包含仍可读取的内容。\n"
	}
	return app.writeOutput([]byte(message))
}
