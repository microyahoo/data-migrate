package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.yaml.in/yaml/v3"
)

func shardLogPageFixture(message, cursor string) record {
	return record{
		"attempt_id": "attempt-1", "has_more": cursor != "", "next_cursor": cursor, "expired": false, "truncated": false,
		"items": []any{record{"occurred_at": "2026-11-13T10:00:00Z", "level": "info", "stage": "copying", "message": message}},
	}
}

func TestShardLogsExportAllWindows(testContext *testing.T) {
	for _, explicitAttempt := range []bool{false, true} {
		name := "latest"
		if explicitAttempt {
			name = "explicit"
		}
		testContext.Run(name, func(testContext *testing.T) {
			destination := filepath.Join(testContext.TempDir(), "shard.log")
			message := strings.Repeat("中文é📦", 150) + "\nsecond line"
			args := []string{"task", "shard", "logs", "--shard-id", "shard-1", "--limit", "1", "--export", destination, "--share", "fixture-share"}
			if explicitAttempt {
				args = append(args, "--attempt", "attempt-1")
			}
			pageIndex := 0
			output, err, calls := runBusiness(testContext, args, func(writer http.ResponseWriter, request *http.Request) {
				query := request.URL.Query()
				if request.Method != http.MethodGet || request.URL.Path != "/api/shards/shard-1/logs" || query.Get("share") != "fixture-share" || query.Get("limit") != "1" {
					testContext.Errorf("unexpected request: %s %s", request.Method, request.URL)
				}
				wantAttempt := "attempt-1"
				if pageIndex == 0 && !explicitAttempt {
					wantAttempt = ""
				}
				if query.Get("attempt_id") != wantAttempt {
					testContext.Errorf("attempt=%q, want %q", query.Get("attempt_id"), wantAttempt)
				}
				var page record
				switch pageIndex {
				case 0:
					if query.Get("cursor") != "" {
						testContext.Error("export did not start at the beginning")
					}
					page = shardLogPageFixture(message, "opaque+/=1")
					page["truncated"] = explicitAttempt
				case 1:
					if query.Get("cursor") != "opaque+/=1" {
						testContext.Error("cursor not passed unchanged")
					}
					page = shardLogPageFixture("", "opaque+/=2")
					page["items"] = []any{}
				case 2:
					if query.Get("cursor") != "opaque+/=2" {
						testContext.Error("wrong final cursor")
					}
					page = shardLogPageFixture("last message", "")
					delete(page["items"].([]any)[0].(record), "stage")
				default:
					testContext.Error("export continued past the end")
					writer.WriteHeader(http.StatusBadRequest)
					return
				}
				pageIndex++
				json.NewEncoder(writer).Encode(page)
			})
			if err != nil || calls != 3 {
				testContext.Fatalf("err=%v calls=%d output=%s", err, calls, output)
			}
			content, err := os.ReadFile(destination)
			want := "2026-11-13T10:00:00Z [info] [copying] " + message + "\n2026-11-13T10:00:00Z [info] last message\n"
			if err != nil || string(content) != want {
				testContext.Fatalf("exported content mismatch: err=%v content=%q", err, content)
			}
			var summary struct {
				File      string `json:"file"`
				AttemptID string `json:"attempt_id"`
				ShardID   string `json:"shard_id"`
				Lines     int    `json:"lines"`
				Truncated bool   `json:"truncated"`
			}
			if err := json.Unmarshal([]byte(output), &summary); err != nil || summary.File != destination || summary.AttemptID != "attempt-1" || summary.ShardID != "shard-1" || summary.Lines != 2 || summary.Truncated != explicitAttempt {
				testContext.Fatalf("invalid summary: %s err=%v", output, err)
			}
			info, err := os.Stat(destination)
			if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
				testContext.Fatalf("file permissions: info=%v err=%v", info, err)
			}
		})
	}
}

func TestShardLogsExportFailureRemovesFile(testContext *testing.T) {
	for _, scenario := range []struct {
		name string
		code int
	}{
		{"forbidden", 3}, {"missing", 4}, {"attempt changed", 6}, {"rate limited attempt changed", 6}, {"expired", 5}, {"rate limited expired", 5}, {"not started", 5},
		{"offline", 5}, {"missing cursor", 6}, {"repeated cursor", 6}, {"cursor cycle", 6}, {"oversized cursor", 6},
		{"invalid item", 6}, {"invalid message", 6}, {"too many items", 6}, {"invalid flags", 6},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			destination := filepath.Join(testContext.TempDir(), "shard.log")
			pageIndex := 0
			output, err, calls := runBusiness(testContext, []string{"task", "shard", "logs", "--shard-id", "shard-1", "--limit", "1", "--export", destination}, func(writer http.ResponseWriter, request *http.Request) {
				pageIndex++
				page := shardLogPageFixture("message", "next")
				if pageIndex > 1 {
					page["has_more"] = false
					switch scenario.name {
					case "forbidden":
						writer.WriteHeader(http.StatusForbidden)
						return
					case "missing":
						writer.WriteHeader(http.StatusNotFound)
						return
					case "attempt changed":
						page["attempt_id"] = "attempt-2"
					case "rate limited attempt changed":
						page["attempt_id"], page["state"] = "attempt-2", "rate_limited"
					case "expired":
						page["expired"] = true
					case "rate limited expired":
						page["expired"], page["state"] = true, "rate_limited"
					case "not started":
						page["state"] = "not_started"
					case "offline":
						page["state"] = "agent_offline"
					case "missing cursor":
						page["has_more"], page["next_cursor"] = true, ""
					case "repeated cursor":
						page["has_more"] = true
					case "cursor cycle":
						page["has_more"], page["next_cursor"] = true, "next-2"
						if pageIndex == 3 {
							page["next_cursor"] = "next"
						}
					case "oversized cursor":
						page["has_more"], page["next_cursor"] = true, strings.Repeat("x", 8193)
					case "invalid item":
						page["items"] = []any{"not an object"}
					case "invalid message":
						page["items"].([]any)[0].(record)["message"] = 123
					case "too many items":
						page["items"] = append(page["items"].([]any), page["items"].([]any)[0])
					case "invalid flags":
						page["has_more"] = "false"
					}
				}
				json.NewEncoder(writer).Encode(page)
			})
			wantCalls := int32(2)
			if scenario.name == "cursor cycle" {
				wantCalls = 3
			}
			if err == nil || code(err) != scenario.code || calls != wantCalls || output != "" {
				testContext.Fatalf("err=%v calls=%d output=%q", err, calls, output)
			}
			if _, err := os.Stat(destination); !os.IsNotExist(err) {
				testContext.Fatalf("partial export remains: %v", err)
			}
		})
	}
}

func TestShardLogsExportOptionsAndExistingFile(testContext *testing.T) {
	for _, scenario := range []string{"empty path", "cursor", "empty cursor", "zero timeout", "negative timeout", "long timeout", "timeout without export", "existing file", "invalid path"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			destination := filepath.Join(testContext.TempDir(), "shard.log")
			args := []string{"task", "shard", "logs", "--shard-id", "shard-1", "--export", destination}
			wantCode := 2
			switch scenario {
			case "empty path":
				args[len(args)-1] = ""
			case "cursor":
				args = append(args, "--attempt", "attempt-1", "--cursor", "next")
			case "empty cursor":
				args = append(args, "--cursor=")
			case "zero timeout":
				args = append(args, "--export-timeout", "0s")
			case "negative timeout":
				args = append(args, "--export-timeout=-1s")
			case "long timeout":
				args = append(args, "--export-timeout", "25h")
			case "timeout without export":
				args = append(args[:5], "--export-timeout", "10m")
			case "existing file":
				wantCode = 6
				if err := os.WriteFile(destination, []byte("keep existing content"), 0600); err != nil {
					testContext.Fatal(err)
				}
			case "invalid path":
				wantCode = 6
				args[len(args)-1] = filepath.Join(destination, "missing", "shard.log")
			}
			output, err, calls := runBusiness(testContext, args, func(writer http.ResponseWriter, request *http.Request) {
				testContext.Error("invalid export made a network request")
			})
			if err == nil || code(err) != wantCode || calls != 0 || output != "" {
				testContext.Fatalf("err=%v calls=%d output=%q", err, calls, output)
			}
			if scenario == "existing file" {
				content, err := os.ReadFile(destination)
				if err != nil || string(content) != "keep existing content" {
					testContext.Fatalf("existing export modified: %q %v", content, err)
				}
			} else if _, err := os.Stat(destination); !os.IsNotExist(err) {
				testContext.Fatalf("unexpected file: %v", err)
			}
		})
	}
}

func TestShardLogsExportSummaryAndEmptyLogs(testContext *testing.T) {
	for _, format := range []string{"table", "json", "yaml"} {
		for _, truncated := range []bool{false, true} {
			testContext.Run(format+"/"+map[bool]string{false: "empty", true: "truncated"}[truncated], func(testContext *testing.T) {
				destination := filepath.Join(testContext.TempDir(), "shard.log")
				page := shardLogPageFixture("message", "")
				page["truncated"] = truncated
				if !truncated {
					page["items"] = []any{}
				}
				body, err := json.Marshal(page)
				if err != nil {
					testContext.Fatal(err)
				}
				output := workerCommandOutput(testContext, []string{"task", "shard", "logs", "--shard-id", "shard-1", "--export", destination, "-o=" + format}, http.MethodGet, "/api/shards/shard-1/logs", string(body), http.StatusOK)
				content, err := os.ReadFile(destination)
				if err != nil || !truncated && len(content) != 0 || truncated && !strings.Contains(string(content), "message") {
					testContext.Fatalf("content=%q err=%v", content, err)
				}
				if format == "table" {
					if !strings.Contains(output, "已导出") || strings.Contains(output, "已截断") != truncated {
						testContext.Fatalf("unexpected summary: %s", output)
					}
				} else {
					var summary record
					if format == "json" {
						err = json.Unmarshal([]byte(output), &summary)
					} else {
						err = yaml.Unmarshal([]byte(output), &summary)
					}
					if err != nil || summary["truncated"] != truncated || summary["attempt_id"] != "attempt-1" {
						testContext.Fatalf("summary=%s err=%v", output, err)
					}
				}
			})
		}
	}
}

func TestShardLogsExportDeadlineAndCancellation(testContext *testing.T) {
	for _, cancelParent := range []bool{false, true} {
		name := "deadline"
		if cancelParent {
			name = "cancellation"
		}
		testContext.Run(name, func(testContext *testing.T) {
			store := remoteTestStore(testContext)
			if _, err := store.access(context.Background(), nil); err != nil {
				testContext.Fatal(err)
			}
			destination := filepath.Join(testContext.TempDir(), "shard.log")
			synctest.Test(testContext, func(testContext *testing.T) {
				var output bytes.Buffer
				app := application{store: store, http: newHTTP(), out: &output}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				calls := 0
				app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls++
					if calls == 1 {
						body, err := json.Marshal(shardLogPageFixture("first message", "next"))
						if err != nil {
							testContext.Fatal(err)
						}
						return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(body))}, nil
					}
					if cancelParent {
						time.AfterFunc(20*time.Millisecond, cancel)
					}
					<-request.Context().Done()
					return nil, request.Context().Err()
				})
				command := app.root()
				command.SetArgs([]string{"task", "shard", "logs", "--shard-id", "shard-1", "--token=fixture-token", "--export", destination, "--export-timeout", "50ms"})
				started := time.Now()
				err := command.ExecuteContext(ctx)
				if cancelParent {
					if !errors.Is(err, context.Canceled) || time.Since(started) != 20*time.Millisecond {
						testContext.Fatalf("cancellation err=%v elapsed=%s", err, time.Since(started))
					}
				} else if err == nil || err.Error() != "log_export_timeout" || code(err) != 7 || time.Since(started) != 50*time.Millisecond {
					testContext.Fatalf("deadline err=%v elapsed=%s", err, time.Since(started))
				}
				if calls != 2 || output.Len() != 0 {
					testContext.Fatalf("calls=%d output=%q", calls, output.String())
				}
				if _, err := os.Stat(destination); !os.IsNotExist(err) {
					testContext.Fatalf("partial export remains: %v", err)
				}
			})
		})
	}
}

func TestShardLogsExportPinsAuthorization(testContext *testing.T) {
	for _, explicitToken := range []bool{false, true} {
		name := "cached session"
		if explicitToken {
			name = "explicit token"
		}
		testContext.Run(name, func(testContext *testing.T) {
			testContext.Setenv("DMCTL_USERNAME", "")
			testContext.Setenv("DMCTL_PASSWORD", "")
			var output bytes.Buffer
			app := application{store: remoteTestStore(testContext), http: newHTTP(), out: &output}
			if _, err := app.store.access(context.Background(), func(cfg *config) error {
				cfg.Session = &session{"prod", "fixture-token", time.Now().Add(time.Hour), "xxxx", "owner-1"}
				return nil
			}); err != nil {
				testContext.Fatal(err)
			}
			destination := filepath.Join(testContext.TempDir(), "shard.log")
			calls := 0
			app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				calls++
				if request.URL.Host != "dataflux.example.com" || request.URL.Path != "/api/shards/shard-1/logs" || request.Header.Get("Authorization") != "Bearer fixture-token" {
					testContext.Fatalf("export changed target or identity: %s %s", request.Method, request.URL)
				}
				page := shardLogPageFixture("last message", "")
				if calls == 1 {
					if _, err := app.store.access(context.Background(), func(cfg *config) error {
						cfg.Environment = "local"
						cfg.Session = &session{"local", "replacement-token", time.Now().Add(time.Hour), "xxxx", "owner-2"}
						return nil
					}); err != nil {
						testContext.Fatal(err)
					}
					page = shardLogPageFixture("first message", "next")
				}
				body, err := json.Marshal(page)
				if err != nil {
					testContext.Fatal(err)
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(body))}, nil
			})
			args := []string{"task", "shard", "logs", "--shard-id", "shard-1", "--export", destination}
			if explicitToken {
				args = append(args, "--token=fixture-token")
			}
			command := app.root()
			command.SetArgs(args)
			if err := command.ExecuteContext(context.Background()); err != nil || calls != 2 {
				testContext.Fatalf("err=%v calls=%d", err, calls)
			}
			content, err := os.ReadFile(destination)
			if err != nil || !strings.Contains(string(content), "first message") || !strings.Contains(string(content), "last message") {
				testContext.Fatalf("content=%q err=%v", content, err)
			}
		})
	}
}

func TestShardLogsExportWithoutLoginRemovesFile(testContext *testing.T) {
	testContext.Setenv("DMCTL_USERNAME", "")
	testContext.Setenv("DMCTL_PASSWORD", "")
	var output bytes.Buffer
	app := application{store: remoteTestStore(testContext), http: newHTTP(), out: &output}
	app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		testContext.Fatal("unauthenticated export made a network request")
		return nil, errors.New("unexpected request")
	})
	destination := filepath.Join(testContext.TempDir(), "shard.log")
	command := app.root()
	command.SetArgs([]string{"task", "shard", "logs", "--shard-id", "shard-1", "--export", destination})
	if err := command.ExecuteContext(context.Background()); err == nil || err.Error() != "login_required" || output.Len() != 0 {
		testContext.Fatalf("err=%v output=%q", err, output.String())
	}
	if _, err := os.Stat(destination); !os.IsNotExist(err) {
		testContext.Fatalf("partial export remains: %v", err)
	}
}

func TestShardLogMessageColumnWidth(testContext *testing.T) {
	for _, scenario := range []struct {
		message string
		clipped bool
	}{
		{strings.Repeat("a", 96), false}, {strings.Repeat("a", 97), true},
		{strings.Repeat("中", 48), false}, {strings.Repeat("中", 49), true},
	} {
		body, err := json.Marshal(shardLogPageFixture(scenario.message, ""))
		if err != nil {
			testContext.Fatal(err)
		}
		output := workerCommandOutput(testContext, []string{"task", "shard", "logs", "--shard-id", "shard-1"}, http.MethodGet, "/api/shards/shard-1/logs", string(body), http.StatusOK)
		for _, section := range strings.Split(output, "\n\n") {
			if strings.HasPrefix(section, "+") {
				assertTableAlignment(testContext, section)
			}
		}
		if strings.Contains(output, scenario.message) == scenario.clipped || strings.Contains(output, "...") != scenario.clipped {
			testContext.Fatalf("unexpected message truncation: %s", output)
		}
		if columnWidth("message") != 96 || columnWidth("stage") != 48 {
			testContext.Fatal("unexpected log column widths")
		}
	}
}
