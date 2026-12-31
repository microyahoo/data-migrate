package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
	"go.yaml.in/yaml/v3"
)

const responseLimit = 4 << 20
const inputLimit = 1 << 20

func commandGroup(name, description string, aliases ...string) *cobra.Command {
	return &cobra.Command{Use: name, Short: description, Aliases: aliases, ValidArgsFunction: cobra.NoFileCompletions, RunE: func(cmd *cobra.Command, args []string) error {
		if len(args) > 0 {
			return failure(2, "unknown_command")
		}
		return cmd.Help()
	}}
}

func (app *application) authenticatedGroup(name, description string, aliases ...string) *cobra.Command {
	group := commandGroup(name, description, aliases...)
	group.PersistentFlags().StringVar(&app.token, "token", "", "One-shot Bearer token")
	group.RegisterFlagCompletionFunc("token", cobra.NoFileCompletions)
	return group
}

func checkID(id string) error {
	if !namePatternID.MatchString(id) || id == "." || id == ".." {
		return failure(2, "invalid_resource_id")
	}
	return nil
}

func checkShardID(id string) error {
	if err := checkID(id); err != nil {
		return failure(2, "invalid_shard_id")
	}
	return nil
}

func withQuery(route string, query url.Values) string {
	if len(query) == 0 {
		return route
	}
	return route + "?" + query.Encode()
}

func addPageFlags(cmd *cobra.Command) {
	cmd.Flags().Int("page", 1, "One page number (1-1000000); never automatically paginate")
	cmd.Flags().Int("size", 10, "Page size (1-100)")
}

func pageQuery(cmd *cobra.Command) (url.Values, error) {
	page, _ := cmd.Flags().GetInt("page")
	size, _ := cmd.Flags().GetInt("size")
	if page < 1 || page > 1000000 || size < 1 || size > 100 {
		return nil, failure(2, "invalid_pagination")
	}
	return url.Values{"page": {strconv.Itoa(page)}, "size": {strconv.Itoa(size)}}, nil
}

func addShareFlag(cmd *cobra.Command) {
	cmd.Flags().String("share", "", "Optional task share credential (may be recorded in shell history)")
	cmd.RegisterFlagCompletionFunc("share", cobra.NoFileCompletions)
}

func shareQuery(cmd *cobra.Command, query url.Values) {
	if value, _ := cmd.Flags().GetString("share"); value != "" {
		query.Set("share", value)
	}
}

func (app *application) request(ctx context.Context, method, route string, body any) (any, error) {
	selected, err := app.selectAuthorization(ctx)
	if err != nil {
		return nil, err
	}
	return selected.request(ctx, method, route, body)
}

func (selected *authorization) request(ctx context.Context, method, route string, body any) (any, error) {
	var result any
	err := selected.authorized(ctx, true, func(client api, token string) error {
		var err error
		result, err = client.request(ctx, method, route, token, body, false)
		return err
	})
	return result, err
}

func (client api) request(ctx context.Context, method, route, token string, body any, mutation bool) (any, error) {
	var encoded []byte
	if body != nil {
		var err error
		encoded, err = json.Marshal(body)
		if err != nil || len(encoded) > inputLimit {
			return nil, failure(2, "invalid_or_oversized_request")
		}
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(encoded)
	}
	data, err := client.exchange(ctx, method, route, token, reader, "application/json", responseLimit, mutation)
	if err != nil {
		return nil, err
	}
	return decodeResponse(data, mutation)
}

func decodeResponse(data []byte, mutation bool) (any, error) {
	var result any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	err := decoder.Decode(&result)
	var trailing any
	if err != nil || result == nil || decoder.Decode(&trailing) != io.EOF {
		if mutation {
			return nil, failure(8, "write_outcome_unknown_invalid_response")
		}
		return nil, failure(6, "invalid_response")
	}
	switch result.(type) {
	case map[string]any, []any:
		return result, nil
	}
	if mutation {
		return nil, failure(8, "write_outcome_unknown_invalid_response")
	}
	return nil, failure(6, "invalid_response")
}

func (app *application) query(cmd *cobra.Command, route string, query url.Values, tableColumns ...string) error {
	result, err := app.request(cmd.Context(), http.MethodGet, withQuery(route, query), nil)
	if err != nil {
		return err
	}
	if size := query.Get("size"); size != "" {
		limit, _ := strconv.Atoi(size)
		object, ok := result.(map[string]any)
		items, isList := object["items"].([]any)
		if !ok || !isList && object["items"] != nil || len(items) > limit {
			return failure(6, "invalid_page_response")
		}
		if _, present := object["items"]; !present {
			return failure(6, "invalid_page_response")
		}
	}
	return app.emit(redact(result, false), tableColumns...)
}

func (app *application) confirm(cmd *cobra.Command, action string) (confirmedTarget, error) {
	selected, err := app.selectAuthorization(cmd.Context())
	if err != nil {
		return confirmedTarget{}, err
	}
	target := confirmedTarget{app: app, selected: selected}
	yes, _ := cmd.Flags().GetBool("yes")
	if !yes {
		identity := "explicit token"
		switch {
		case selected.anonymous:
			identity = "anonymous"
		case selected.passwordAuth:
			identity = "environment account " + selected.username
		case selected.explicitToken == "":
			identity = "cached account " + selected.config.Session.Username
		}
		answer, err := app.prompt(cmd.Context(), fmt.Sprintf("[%s] [%s] %s? Type yes: ", confirmationTargetLabel(selected), cell(identity), cell(action)), false)
		if err != nil {
			var problem *problem
			if errors.As(err, &problem) && problem.message == "interactive_terminal_required" {
				return confirmedTarget{}, failure(2, "confirmation_requires_yes")
			}
			return confirmedTarget{}, err
		}
		if answer != "yes" {
			return confirmedTarget{}, failure(2, "confirmation_required")
		}
	}
	return target, target.check(cmd.Context())
}

func confirmationTargetLabel(selected *authorization) string {
	label := selected.config.Environment
	if isLocalEnvironment(selected.config.Environment) {
		label += " " + selected.client.server
	}
	return label
}

func addYes(cmd *cobra.Command) {
	cmd.Flags().Bool("yes", false, "Confirm this operation; required without an interactive terminal")
}

func (app *application) mutate(cmd *cobra.Command, method, route string, body any, tableColumns ...string) error {
	target, err := app.confirm(cmd, method+" "+route)
	if err != nil {
		return err
	}
	var result any
	err = target.authorized(cmd.Context(), func(client api, token string) error {
		var err error
		result, err = client.request(cmd.Context(), method, route, token, body, true)
		return err
	})
	if err != nil {
		return err
	}
	if err := validateAcknowledgment(method, route, result); err != nil {
		return err
	}
	if strings.HasSuffix(route, "/share") {
		object := result.(map[string]any)
		id := strings.TrimSuffix(strings.TrimPrefix(route, "/api/tasks/"), "/share")
		object["share_url"] = environmentServer(target.selected.config.Environment) + "/static/#/task/" + url.PathEscape(id) + "?share=" + url.QueryEscape(object["share_token"].(string))
	}
	if len(tableColumns) == 0 {
		tableColumns = []string{"action_result", cmd.Parent().Name(), cmd.Name()}
	}
	if err := app.emit(redact(result, strings.HasSuffix(route, "/share")), tableColumns...); err != nil {
		return failure(8, "write_succeeded_output_failed_do_not_retry")
	}
	return nil
}

func validateAcknowledgment(method, route string, result any) error {
	object, ok := result.(map[string]any)
	valid := ok && len(object) > 0
	nonempty := func(key string) bool {
		text, ok := object[key].(string)
		return ok && text != ""
	}
	switch {
	case method == http.MethodDelete && object["acknowledged"] == true:
	case strings.HasSuffix(route, "/share"):
		valid = valid && nonempty("share_token")
	case strings.HasSuffix(route, "/visibility"):
		_, hasBool := object["is_public"].(bool)
		valid = valid && hasBool
	case strings.HasSuffix(route, "/scan"):
		valid = valid && nonempty("status")
	case strings.HasSuffix(route, "/paths-file"):
		valid = valid && nonempty("task_id") && nonempty("status")
	case route == "/api/remotes/confirm":
		valid = valid && nonempty("worker_id")
	case strings.HasSuffix(route, "/log-level"):
		valid = valid && nonempty("level")
	case strings.HasPrefix(route, "/api/remotes"):
		remote, ok := object["remote"].(map[string]any)
		id, hasID := remote["id"].(string)
		valid = valid && ok && hasID && id != ""
	default:
		valid = valid && nonempty("id")
	}
	if !valid {
		return failure(8, "write_outcome_unknown_invalid_acknowledgment")
	}
	return nil
}

func readObject(ctx context.Context, path string, allowed map[string]bool) (record, error) {
	file, info, err := openRegularInput(ctx, path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if info.Size() > inputLimit {
		return nil, failure(2, "input_file_must_be_regular_and_at_most_1MiB")
	}
	data, err := io.ReadAll(io.LimitReader(file, inputLimit+1))
	if canceled := ctx.Err(); canceled != nil {
		return nil, canceled
	}
	if err != nil || len(data) > inputLimit {
		return nil, failure(2, "input_file_unreadable_or_too_large")
	}
	var object record
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var extra any
	if err = decoder.Decode(&object); err != nil || len(object) == 0 || decoder.Decode(&extra) != io.EOF {
		return nil, failure(2, "invalid_input_object")
	}
	for key := range object {
		if !allowed[key] {
			return nil, failure(2, "unsupported_input_field")
		}
	}
	return object, nil
}

func fieldSet(names string) map[string]bool {
	fields := map[string]bool{}
	for _, name := range strings.Fields(names) {
		fields[name] = true
	}
	return fields
}

func redact(value any, allowShare bool) any {
	switch value := value.(type) {
	case map[string]any:
		for key, item := range value {
			lower := strings.ToLower(key)
			if lower == "share_token" && !allowShare || strings.Contains(lower, "password") || strings.Contains(lower, "secret") || lower == "access_token" || lower == "refresh_token" || lower == "rc_pass" {
				value[key] = "[REDACTED]"
				continue
			}
			if key == "params" {
				if params, ok := item.(map[string]any); ok {
					visible := fieldSet("dm_region dm_path_display dm_path_actual root host port user provider endpoint region sftp_enabled key_file")
					for param := range params {
						if !visible[param] {
							params[param] = "[REDACTED]"
						}
					}
				}
			}
			value[key] = redact(item, allowShare)
		}
	case []any:
		for index := range value {
			value[index] = redact(value[index], allowShare)
		}
	}
	return value
}

func setYAMLBlockStyle(node *yaml.Node) {
	node.Style = 0
	for _, child := range node.Content {
		setYAMLBlockStyle(child)
	}
}

func (app *application) emit(result any, tableColumns ...string) error {
	data, err := json.Marshal(result)
	if err != nil {
		return failure(6, "output_failed")
	}
	switch app.format {
	case "json", "ndjson":
		data = append(data, '\n')
	case "yaml":
		var node yaml.Node
		if err = yaml.Unmarshal(data, &node); err == nil {
			setYAMLBlockStyle(&node)
			var output bytes.Buffer
			encoder := yaml.NewEncoder(&output)
			encoder.SetIndent(2)
			err = encoder.Encode(&node)
			if err == nil {
				err = encoder.Close()
			}
			data = output.Bytes()
		}
	default:
		var normalized any
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.UseNumber()
		err = decoder.Decode(&normalized)
		if err == nil {
			if len(tableColumns) == 1 && tableColumns[0] == "brief" {
				object, ok := normalized.(map[string]any)
				if !ok {
					return failure(6, "invalid_response")
				}
				data = renderBrief(object)
			} else if len(tableColumns) > 0 && tableColumns[0] == "action_result" {
				data = renderActionResult(normalized, tableColumns[1], tableColumns[2])
			} else if len(tableColumns) == 1 && tableColumns[0] == "remote_details" {
				object, ok := normalized.(map[string]any)
				if !ok {
					return failure(6, "invalid_response")
				}
				data = renderRemoteDetails(object)
			} else if len(tableColumns) > 0 && tableColumns[0] == "fs_output" {
				object, ok := normalized.(map[string]any)
				if !ok {
					return failure(6, "invalid_response")
				}
				data = renderFilesystemOutput(object, tableColumns[1])
			} else if len(tableColumns) > 0 && tableColumns[0] == "shard_progress" {
				data = renderShardProgress(normalized, tableColumns[1:]...)
			} else if len(tableColumns) == 1 && tableColumns[0] == "task_summary" {
				data = renderTaskPage(normalized)
			} else if len(tableColumns) == 1 && tableColumns[0] == "task_details" {
				object, ok := normalized.(map[string]any)
				if !ok {
					return failure(6, "invalid_response")
				}
				data = renderTaskDetails(object)
			} else if len(tableColumns) == 1 && tableColumns[0] == "shard_details" {
				object, ok := normalized.(map[string]any)
				if !ok {
					return failure(6, "invalid_response")
				}
				data = renderShardDetails(object)
			} else if len(tableColumns) == 1 && tableColumns[0] == "shard_list" {
				data = renderShardPage(normalized)
			} else if len(tableColumns) == 1 && tableColumns[0] == "task_errors" {
				data = renderTaskErrorPage(normalized)
			} else if len(tableColumns) == 1 && tableColumns[0] == "filter_paths" {
				data = renderFilterPathPage(normalized)
			} else if len(tableColumns) > 0 && strings.HasPrefix(tableColumns[0], "worker_") {
				data = renderWorkerOutput(normalized, tableColumns...)
			} else if len(tableColumns) > 0 && strings.HasPrefix(tableColumns[0], "pool_") {
				data = renderPoolOutput(normalized, tableColumns...)
			} else if len(tableColumns) > 1 && tableColumns[0] == "log_level" {
				object, ok := normalized.(map[string]any)
				if !ok {
					return failure(6, "invalid_response")
				}
				data = renderTable([]any{object}, tableColumns[1:]...)
			} else {
				if object, ok := normalized.(map[string]any); ok && object["id"] != nil && object["source_fs"] != nil {
					normalized = taskDisplayDetails(object)
				}
				data = renderTable(normalized, tableColumns...)
			}
		}
	}
	if err != nil {
		return failure(6, "output_failed")
	}
	return app.writeOutput(data)
}

func (app *application) writeOutput(data []byte) error {
	count, err := app.out.Write(data)
	if err != nil || count != len(data) {
		return failure(6, "output_failed")
	}
	return nil
}

func cell(value any) string {
	if text, ok := value.(string); ok {
		return strings.TrimSuffix(strings.TrimPrefix(strconv.Quote(text), `"`), `"`)
	}
	data, _ := json.Marshal(value)
	return string(data)
}

func tableField(object map[string]any, field string) (any, bool) {
	if parent, child, nested := strings.Cut(field, "."); nested {
		object, _ = object[parent].(map[string]any)
		field = child
	}
	value, present := object[field]
	if field == "effective_max_shards" && (!present || value == nil) {
		configured := object["max_shards"]
		if limit, err := strconv.Atoi(cell(configured)); err == nil && limit > 0 {
			return configured, true
		}
	}
	return value, present
}

func renderTable(result any, columns ...string) []byte {
	var buffer bytes.Buffer
	fixedColumns := len(columns) > 0
	var items []any
	var pagination map[string]any
	if object, ok := result.(map[string]any); ok {
		_, hasItems := object["items"]
		if hasItems {
			pagination = object
		}
		details := make(map[string]any, len(object))
		for key := range object {
			if key == "items" {
				items, _ = object[key].([]any)
				continue
			}
			if hasItems {
				switch key {
				case "facets", "page", "size", "total", "next_cursor", "truncated", "has_more":
					continue
				}
			}
			details[key] = object[key]
		}
		renderDetails(&buffer, details, "")
	} else {
		items, _ = result.([]any)
	}
	if len(items) > 0 {
		if !fixedColumns {
			for _, candidate := range strings.Fields("id name code task_type status region scheduling_state shard_id worker_id attempt_id occurred_at level stage message error.code error.user_message error.technical_message full_path source_fs destination_fs progress_pct shards_done shards_total bytes_done speed") {
				for _, item := range items {
					if object, ok := item.(map[string]any); ok {
						if _, present := tableField(object, candidate); present {
							columns = append(columns, candidate)
							break
						}
					}
				}
			}
		}
		rows := make([][]string, 0, len(items)+1)
		headers := make([]string, len(columns))
		for index, column := range columns {
			headers[index] = fieldLabel(column)
		}
		if len(headers) > 0 {
			rows = append(rows, headers)
		}
		for _, item := range items {
			object, ok := item.(map[string]any)
			if !ok || len(columns) == 0 {
				renderTaskDetailFields(&buffer, []taskDisplayField{{"value", item}}, "")
				continue
			}
			values := make([]string, len(columns))
			for index, column := range columns {
				value, _ := tableField(object, column)
				values[index] = tableCell(column, value)
			}
			rows = append(rows, values)
		}
		widths := make([]int, len(columns))
		for _, row := range rows {
			for index, value := range row {
				row[index] = truncateDisplay(value, columnWidth(columns[index]), "...")
				widths[index] = max(widths[index], displayWidth(row[index]))
			}
		}
		if buffer.Len() > 0 {
			buffer.WriteByte('\n')
		}
		border := "+"
		for _, width := range widths {
			border += strings.Repeat("-", width+2) + "+"
		}
		if len(columns) > 0 {
			fmt.Fprintln(&buffer, border)
		}
		for rowIndex, row := range rows {
			for index, value := range row {
				buffer.WriteString("| " + value)
				buffer.WriteString(strings.Repeat(" ", widths[index]-displayWidth(value)+1))
			}
			buffer.WriteString("|\n")
			if rowIndex == 0 || rowIndex == len(rows)-1 {
				fmt.Fprintln(&buffer, border)
			}
		}
	} else if items != nil || pagination != nil {
		fmt.Fprintln(&buffer, "暂无数据")
	}
	if pagination != nil {
		renderPageFooter(&buffer, pagination)
		metadata := make(map[string]any)
		for _, key := range []string{"next_cursor", "truncated", "has_more"} {
			if value := pagination[key]; value != nil {
				metadata[key] = value
			}
		}
		if len(metadata) > 0 {
			buffer.WriteByte('\n')
			renderDetails(&buffer, metadata, "")
		}
	}
	return buffer.Bytes()
}

func renderPageFooter(buffer *bytes.Buffer, page map[string]any) {
	parts := []string{}
	for _, field := range []struct{ key, before, after string }{{"page", "第 ", " 页"}, {"size", "每页 ", " 条"}, {"total", "共 ", " 条"}} {
		if value := page[field.key]; value != nil {
			parts = append(parts, field.before+cell(value)+field.after)
		}
	}
	if len(parts) > 0 {
		fmt.Fprintln(buffer, strings.Join(parts, " · "))
	}
}

func renderDetails(buffer *bytes.Buffer, object map[string]any, indent string) {
	renderTaskDetailFields(buffer, sortedTaskDetailFields(object), indent)
}
