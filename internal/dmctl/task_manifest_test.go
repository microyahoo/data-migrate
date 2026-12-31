package dmctl

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestCreateManifestRejectsInvalidInputBeforeRequest(t *testing.T) {
	for _, flags := range []string{
		"--manifest-source src:list --region aliyun",
		"--manifest-source src:list --list-type invalid --region aliyun",
		"--manifest-source src:list --list-type file",
		"--manifest-source src: --list-type file --region aliyun",
		"--manifest-source list.txt --list-type file --region aliyun",
		"--manifest-source src:list --manifest-file missing --list-type file --region aliyun",
		"--manifest-file missing --list-type file",
		"--manifest-file missing --list-type file --region aliyun",
		"--manifest-source src:list --list-type file --region aliyun --type warmup",
		"--manifest-source src:list --list-type file --region aliyun --list-first-copy",
		"--manifest-source src:list --list-type file --region aliyun --diff-precheck",
		"--manifest-source src:list --list-type file --region aliyun --filter-type dir_list",
		"--manifest-source src:list --list-type file --region aliyun --path item",
		"--manifest-source src:list --list-type file --region aliyun --delay-hours 1",
		"--manifest-source src:list --list-type file --region aliyun --schedule invalid",
		"--manifest-source src:list --list-type file --region aliyun --timeout 0s",
		"--manifest-source src:list --list-type file --region aliyun --timeout 25h",
		"--manifest-file=",
		"--manifest-source=",
		"--list-type file",
		"--region aliyun",
		"--timeout 1m",
	} {
		t.Run(flags, func(t *testing.T) {
			args := []string{"task", "create", "--name", "fixture", "--source", "src:", "--destination", "dst:", "--yes"}
			args = append(args, strings.Fields(flags)...)
			output, err, calls := runBusiness(t, args, func(http.ResponseWriter, *http.Request) {
				t.Error("invalid input reached server")
			})
			if err == nil || code(err) != 2 || calls != 0 || output != "" {
				t.Fatalf("calls=%d err=%v output=%s", calls, err, output)
			}
		})
	}
}

func TestCreateManifestPartialFailureDoesNotRepeatWrite(t *testing.T) {
	for _, failureAt := range []string{"create", "preflight", "upload", "wrong-task"} {
		t.Run(failureAt, func(t *testing.T) {
			creates, uploads := 0, 0
			args := []string{"task", "create", "--name", "fixture", "--source", "src:", "--destination", "dst:", "--manifest-source", "src:paths.txt", "--list-type", "file", "--region", "aliyun", "--yes"}
			output, err, calls := runBusiness(t, args, func(writer http.ResponseWriter, request *http.Request) {
				switch request.URL.Path {
				case "/api/tasks/sync":
					creates++
					if failureAt == "create" {
						writer.WriteHeader(http.StatusServiceUnavailable)
						io.WriteString(writer, `{}`)
						return
					}
					io.WriteString(writer, `{"id":"task-1"}`)
				case "/api/tasks/task-1":
					if failureAt == "preflight" {
						writer.WriteHeader(http.StatusForbidden)
						io.WriteString(writer, `{}`)
						return
					}
					io.WriteString(writer, `{"id":"task-1","manifest_mode":true}`)
				case "/api/tasks/task-1/paths-file":
					uploads++
					if failureAt == "upload" {
						writer.WriteHeader(http.StatusServiceUnavailable)
						io.WriteString(writer, `{}`)
						return
					}
					io.WriteString(writer, `{"task_id":"other-task","status":"importing"}`)
				default:
					t.Errorf("unexpected request: %s %s", request.Method, request.URL.Path)
				}
			})
			if err == nil || code(err) != 8 || creates != 1 {
				t.Fatalf("creates=%d uploads=%d err=%v output=%s", creates, uploads, err, output)
			}
			if failureAt == "create" {
				if calls != 1 || uploads != 0 || output != "" {
					t.Fatalf("retried uncertain creation: calls=%d output=%s", calls, output)
				}
				return
			}
			var result record
			if json.Unmarshal([]byte(output), &result) != nil || result["task_id"] != "task-1" || result["created"] != true || result["stage"] != "manifest_upload" || result["error"] == nil {
				t.Fatalf("missing partial creation result: %s", output)
			}
			wantCalls, wantUploads := int32(3), 1
			if failureAt == "preflight" {
				wantCalls, wantUploads = 2, 0
			}
			if calls != wantCalls || uploads != wantUploads {
				t.Fatalf("calls=%d uploads=%d", calls, uploads)
			}
		})
	}
}
