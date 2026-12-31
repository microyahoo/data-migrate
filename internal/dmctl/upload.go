package dmctl

import (
	"bytes"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

type manifestReader struct {
	file     *os.File
	original os.FileInfo
	reader   io.LimitedReader
}

func (reader *manifestReader) check() error {
	current, err := reader.file.Stat()
	if err != nil {
		return failure(2, "input_file_unreadable")
	}
	if current.Size() != reader.original.Size() || !current.ModTime().Equal(reader.original.ModTime()) {
		return failure(2, "manifest_file_changed")
	}
	return nil
}

func (reader *manifestReader) Read(buffer []byte) (int, error) {
	count, err := reader.reader.Read(buffer)
	if err == io.EOF {
		if reader.reader.N > 0 {
			return count, io.ErrUnexpectedEOF
		}
		if err := reader.check(); err != nil {
			return count, err
		}
	}
	return count, err
}

type taskManifest struct {
	filePath string
	source   string
	listType string
	region   string
	timeout  time.Duration
	reader   *manifestReader
}

func prepareTaskManifest(cmd *cobra.Command, kind string, body record) (*taskManifest, error) {
	filePath, _ := cmd.Flags().GetString("manifest-file")
	source, _ := cmd.Flags().GetString("manifest-source")
	listType, _ := cmd.Flags().GetString("list-type")
	region, _ := cmd.Flags().GetString("region")
	timeout, _ := cmd.Flags().GetDuration("timeout")
	if filePath == "" && source == "" {
		for _, flag := range []string{"manifest-file", "manifest-source", "list-type", "region", "timeout"} {
			if cmd.Flags().Changed(flag) {
				return nil, failure(2, "manifest_input_required")
			}
		}
		return nil, nil
	}
	if (filePath == "") == (source == "") || listType != "file" && listType != "dir" {
		return nil, failure(2, "choose_manifest_file_or_source_and_list_type")
	}
	if kind != "sync" && kind != "landing" || body["list_first_copy"] == true || body["diff_precheck"] == true {
		return nil, failure(2, "manifest_conflicts_with_task_mode")
	}
	if filter, ok := body["filter_type"]; ok && filter != listType+"_list" {
		return nil, failure(2, "manifest_filter_type_mismatch")
	}
	if value, ok := body["schedule"].(string); ok && value != "" {
		return nil, failure(2, "manifest_schedule_not_supported")
	}
	if value, ok := body["delay_hours"]; ok && cell(value) != "0" {
		return nil, failure(2, "manifest_delay_not_supported")
	}
	if source == "" && region != "" {
		return nil, failure(2, "region_requires_remote_source")
	}
	if source != "" {
		remote, path, found := strings.Cut(source, ":")
		if !found || strings.TrimSpace(remote) == "" || strings.TrimSpace(path) == "" || strings.TrimSpace(region) == "" {
			return nil, failure(2, "remote_manifest_requires_path_and_region")
		}
	}
	if len(source) > 64<<10 || len(region) > 64<<10 {
		return nil, failure(2, "manifest_form_field_too_large")
	}
	if timeout <= 0 || timeout > 24*time.Hour {
		return nil, failure(2, "invalid_upload_timeout")
	}
	body["manifest_mode"] = true
	body["filter_type"] = listType + "_list"
	if err := validateTaskCreation(kind, body); err != nil {
		return nil, err
	}
	manifest := &taskManifest{filePath: filePath, source: source, listType: listType, region: region, timeout: timeout}
	if filePath != "" {
		file, info, err := openRegularInput(cmd.Context(), filePath)
		if err != nil {
			return nil, err
		}
		if info.Size() == 0 || info.Size() > (10<<30)-(64<<10) {
			file.Close()
			return nil, failure(2, "manifest_must_be_nonempty_regular_file_under_10GiB")
		}
		manifest.reader = &manifestReader{file: file, original: info, reader: io.LimitedReader{R: file, N: info.Size()}}
	}
	return manifest, nil
}

func (manifest *taskManifest) close() {
	if manifest.reader != nil {
		manifest.reader.file.Close()
	}
}

func (manifest *taskManifest) upload(cmd *cobra.Command, target confirmedTarget, client api, token, taskID string) (any, error) {
	var buffer bytes.Buffer
	form := multipart.NewWriter(&buffer)
	for _, field := range []struct{ name, value string }{{"list_type", manifest.listType + "_list"}, {"source_fs", manifest.source}, {"region", manifest.region}} {
		if field.value != "" {
			if err := form.WriteField(field.name, field.value); err != nil {
				return nil, failure(6, "multipart_failed")
			}
		}
	}
	if manifest.reader != nil {
		if _, err := form.CreateFormFile("file", filepath.Base(manifest.filePath)); err != nil {
			return nil, failure(6, "multipart_failed")
		}
	}
	header := append([]byte(nil), buffer.Bytes()...)
	buffer.Reset()
	if err := form.Close(); err != nil {
		return nil, failure(6, "multipart_failed")
	}
	readers := []io.Reader{bytes.NewReader(header)}
	if manifest.reader != nil {
		readers = append(readers, manifest.reader)
	}
	readers = append(readers, bytes.NewReader(buffer.Bytes()))
	route := "/api/tasks/" + taskID
	data, err := client.exchange(cmd.Context(), http.MethodGet, route, token, nil, "", responseLimit, false)
	if err != nil {
		return nil, err
	}
	detail, err := decodeResponse(data, false)
	if err != nil {
		return nil, err
	}
	object, ok := detail.(map[string]any)
	if !ok || object["id"] != taskID || object["manifest_mode"] != true {
		return nil, failure(5, "task_is_not_manifest_mode")
	}
	if err := target.check(cmd.Context()); err != nil {
		return nil, err
	}
	if manifest.reader != nil {
		if err := manifest.reader.check(); err != nil {
			return nil, err
		}
	}
	httpClient := *client.http
	httpClient.Timeout = manifest.timeout
	client.http = &httpClient
	data, err = client.exchange(cmd.Context(), http.MethodPost, route+"/paths-file", token, io.MultiReader(readers...), form.FormDataContentType(), responseLimit, true)
	if err != nil {
		return nil, err
	}
	result, err := decodeResponse(data, true)
	if err != nil {
		return nil, err
	}
	if err := validateAcknowledgment(http.MethodPost, route+"/paths-file", result); err != nil {
		return nil, err
	}
	if result.(map[string]any)["task_id"] != taskID {
		return nil, failure(8, "write_outcome_unknown_task_id_mismatch")
	}
	return result, nil
}

func (app *application) createTaskWithManifest(cmd *cobra.Command, kind string, body record, manifest *taskManifest) error {
	target, err := app.confirm(cmd, "创建 "+kind+" 任务并提交 "+manifest.listType+" 清单")
	if err != nil {
		return err
	}
	var result any
	var taskID string
	err = target.authorized(cmd.Context(), func(client api, token string) error {
		if manifest.reader != nil {
			if err := manifest.reader.check(); err != nil {
				return err
			}
		}
		route := "/api/tasks/" + kind
		created, err := client.request(cmd.Context(), http.MethodPost, route, token, body, true)
		if err != nil {
			return err
		}
		if err := validateAcknowledgment(http.MethodPost, route, created); err != nil {
			return err
		}
		taskID = created.(map[string]any)["id"].(string)
		if err := checkID(taskID); err != nil {
			return failure(8, "write_outcome_unknown_invalid_task_id")
		}
		if err := target.check(cmd.Context()); err != nil {
			return err
		}
		result, err = manifest.upload(cmd, target, client, token, taskID)
		return err
	})
	if err != nil {
		if taskID == "" {
			return err
		}
		if emitErr := app.emit(record{"task_id": taskID, "created": true, "stage": "manifest_upload", "error": err.Error(), "message": "任务已创建，但清单提交未确认成功；请查看任务详情，不要直接重复创建。"}); emitErr != nil {
			return failure(8, "write_succeeded_output_failed_do_not_retry")
		}
		return failure(8, "task_created_manifest_incomplete_do_not_recreate")
	}
	if err := app.emit(redact(result, false), "action_result", "tasks", "create"); err != nil {
		return failure(8, "write_succeeded_output_failed_do_not_retry")
	}
	return nil
}
