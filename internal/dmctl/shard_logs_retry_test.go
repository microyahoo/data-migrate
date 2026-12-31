package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestShardLogsExportRetriesRateLimitedWindows(testContext *testing.T) {
	for _, scenario := range []struct {
		name            string
		explicitAttempt bool
		rateLimits      []int
		requestTimes    []time.Duration
	}{
		{"first window", false, []int{1, 0}, []time.Duration{0, 500 * time.Millisecond, 500 * time.Millisecond}},
		{"next window", false, []int{0, 1}, []time.Duration{0, 0, 500 * time.Millisecond}},
		{"explicit attempt", true, []int{1, 0}, []time.Duration{0, 500 * time.Millisecond, 500 * time.Millisecond}},
		{"capped backoff and reset", false, []int{0, 5, 1}, []time.Duration{0, 0, 500 * time.Millisecond, 1500 * time.Millisecond, 3500 * time.Millisecond, 5500 * time.Millisecond, 7500 * time.Millisecond, 7500 * time.Millisecond, 8 * time.Second}},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			configStore := remoteTestStore(testContext)
			if _, err := configStore.access(context.Background(), nil); err != nil {
				testContext.Fatal(err)
			}
			destination := filepath.Join(testContext.TempDir(), "shard.log")
			synctest.Test(testContext, func(testContext *testing.T) {
				var output bytes.Buffer
				app := application{store: configStore, http: newHTTP(), out: &output}
				started := time.Now()
				window, throttled, calls := 0, 0, 0
				app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
					if calls >= len(scenario.requestTimes) || time.Since(started) != scenario.requestTimes[calls] {
						testContext.Fatalf("request %d at %s, expected schedule %v", calls, time.Since(started), scenario.requestTimes)
					}
					query := request.URL.Query()
					wantAttempt := "attempt-1"
					if calls == 0 && !scenario.explicitAttempt {
						wantAttempt = ""
					}
					wantCursor := ""
					if window > 0 {
						wantCursor = fmt.Sprintf("opaque+/=%d", window)
					}
					if request.URL.Path != "/api/shards/shard-1/logs" || query.Get("attempt_id") != wantAttempt || query.Get("cursor") != wantCursor || query.Get("share") != "fixture-share" || query.Get("limit") != "1" || request.Header.Get("Authorization") != "Bearer fixture-token" {
						testContext.Fatalf("request changed scope or cursor: %s", request.URL)
					}
					calls++
					page := shardLogPageFixture(fmt.Sprintf("message-%d", window), "")
					if throttled < scenario.rateLimits[window] {
						throttled++
						page["state"] = "rate_limited"
						page["items"] = []any{}
					} else {
						window++
						throttled = 0
						if window < len(scenario.rateLimits) {
							page["has_more"] = true
							page["next_cursor"] = fmt.Sprintf("opaque+/=%d", window)
						}
					}
					body, err := json.Marshal(page)
					if err != nil {
						testContext.Fatal(err)
					}
					return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(body))}, nil
				})
				args := []string{"task", "shard", "logs", "--shard-id", "shard-1", "--export", destination, "--limit", "1", "--share", "fixture-share", "--token=fixture-token", "-ojson"}
				if scenario.explicitAttempt {
					args = append(args, "--attempt", "attempt-1")
				}
				command := app.root()
				command.SetArgs(args)
				if err := command.ExecuteContext(context.Background()); err != nil {
					testContext.Fatal(err)
				}
				if calls != len(scenario.requestTimes) || window != len(scenario.rateLimits) {
					testContext.Fatalf("requests=%d windows=%d", calls, window)
				}
				content, err := os.ReadFile(destination)
				var want strings.Builder
				for index := range scenario.rateLimits {
					fmt.Fprintf(&want, "2026-11-13T10:00:00Z [info] [copying] message-%d\n", index)
				}
				if err != nil || string(content) != want.String() {
					testContext.Fatalf("export skipped or duplicated logs: content=%q err=%v", content, err)
				}
				var summary struct {
					Lines int `json:"lines"`
				}
				if err := json.Unmarshal(output.Bytes(), &summary); err != nil || summary.Lines != window {
					testContext.Fatalf("summary=%s err=%v", output.String(), err)
				}
			})
		})
	}
}

func TestShardLogsExportRateLimitWaitHonorsContext(testContext *testing.T) {
	for _, cancelParent := range []bool{false, true} {
		name := "deadline"
		if cancelParent {
			name = "cancellation"
		}
		testContext.Run(name, func(testContext *testing.T) {
			configStore := remoteTestStore(testContext)
			if _, err := configStore.access(context.Background(), nil); err != nil {
				testContext.Fatal(err)
			}
			destination := filepath.Join(testContext.TempDir(), "shard.log")
			synctest.Test(testContext, func(testContext *testing.T) {
				var output bytes.Buffer
				app := application{store: configStore, http: newHTTP(), out: &output}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				calls := 0
				app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls++
					page := shardLogPageFixture("first message", "next")
					if calls > 1 {
						page["state"], page["items"] = "rate_limited", []any{}
						if request.URL.Query().Get("attempt_id") != "attempt-1" || request.URL.Query().Get("cursor") != "next" {
							testContext.Fatalf("retry changed attempt or cursor: %s", request.URL)
						}
						if cancelParent && calls == 2 {
							time.AfterFunc(20*time.Millisecond, cancel)
						}
					}
					body, err := json.Marshal(page)
					if err != nil {
						testContext.Fatal(err)
					}
					return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(body))}, nil
				})
				command := app.root()
				command.SetArgs([]string{"task", "shard", "logs", "--shard-id", "shard-1", "--export", destination, "--export-timeout", "750ms", "--token=fixture-token"})
				started := time.Now()
				err := command.ExecuteContext(ctx)
				wantCalls := 3
				if cancelParent {
					wantCalls = 2
					if !errors.Is(err, context.Canceled) || time.Since(started) != 20*time.Millisecond {
						testContext.Fatalf("cancellation err=%v elapsed=%s", err, time.Since(started))
					}
				} else if err == nil || err.Error() != "log_export_timeout" || code(err) != 7 || time.Since(started) != 750*time.Millisecond {
					testContext.Fatalf("deadline err=%v elapsed=%s", err, time.Since(started))
				}
				if calls != wantCalls || output.Len() != 0 {
					testContext.Fatalf("calls=%d output=%s", calls, output.String())
				}
				if _, err := os.Stat(destination); !os.IsNotExist(err) {
					testContext.Fatalf("partial export remains: %v", err)
				}
			})
		})
	}
}
