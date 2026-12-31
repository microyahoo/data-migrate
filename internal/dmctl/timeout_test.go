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
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestRequestDeadlineDuringGETBackoff(testContext *testing.T) {
	synctest.Test(testContext, func(testContext *testing.T) {
		calls := 0
		client := api{newHTTP(), "https://fixture.invalid"}
		client.http.Timeout = 20 * time.Millisecond
		client.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
			calls++
			return nil, errors.New("fixture dial failure")
		})
		started := time.Now()
		_, err := client.exchange(context.Background(), http.MethodGet, "/fixture", "fixture-token", nil, "", 100, false)
		if err == nil || code(err) != 7 || err.Error() != "network_error" || calls != 1 {
			testContext.Fatalf("backoff deadline classification: err=%v code=%d calls=%d", err, code(err), calls)
		}
		if elapsed := time.Since(started); elapsed != 20*time.Millisecond {
			testContext.Fatalf("backoff deadline elapsed=%s, want 20ms of virtual time", elapsed)
		}
	})
}

func TestRequestTimeoutAndCancellationExitCodes(testContext *testing.T) {
	for _, scenario := range []struct {
		name                string
		parentState         string
		mutation            bool
		wantCode, wantCalls int
	}{
		{"internal deadline during backoff", "active", false, 7, 1},
		{"parent deadline during backoff", "deadline", false, 7, 1},
		{"user cancellation during backoff", "cancel", false, 130, 1},
		{"parent already expired", "expired", false, 7, 0},
		{"user already canceled", "canceled", false, 130, 0},
		{"write request deadline", "active", true, 8, 1},
		{"write parent deadline", "deadline", true, 8, 1},
		{"write user cancellation", "cancel", true, 8, 1},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			var output bytes.Buffer
			errorPath := filepath.Join(testContext.TempDir(), "stderr")
			errorOutput, err := os.Create(errorPath)
			if err != nil {
				testContext.Fatal(err)
			}
			defer errorOutput.Close()
			app := application{store: testStore(testContext), http: newHTTP(), out: &output, errOut: errorOutput}
			if _, err := app.store.access(context.Background(), nil); err != nil {
				testContext.Fatal(err)
			}
			synctest.Test(testContext, func(testContext *testing.T) {
				app.http.Timeout = 20 * time.Millisecond
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				switch scenario.parentState {
				case "deadline", "expired":
					deadline := time.Now().Add(50 * time.Millisecond)
					if scenario.parentState == "expired" {
						deadline = time.Now().Add(-time.Second)
					}
					var cancelDeadline context.CancelFunc
					ctx, cancelDeadline = context.WithDeadline(ctx, deadline)
					defer cancelDeadline()
					app.http.Timeout = time.Second
				case "canceled":
					cancel()
				case "cancel":
					app.http.Timeout = time.Second
				}
				calls := 0
				var cancelTimer *time.Timer
				defer func() {
					if cancelTimer != nil {
						cancelTimer.Stop()
					}
				}()
				app.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls++
					if calls == 1 && scenario.parentState == "cancel" {
						cancelTimer = time.AfterFunc(20*time.Millisecond, cancel)
					}
					if scenario.mutation {
						<-request.Context().Done()
						return nil, request.Context().Err()
					}
					return nil, errors.New("fixture dial failure")
				})
				args := []string{"tasks", "detail", "--task-id", "task-1", "--token=fixture-token", "-o=json"}
				if scenario.mutation {
					args = []string{"tasks", "stop", "--task-id", "task-1", "--yes", "--token=fixture-token", "-o=json"}
				}
				status := app.execute(ctx, args)
				if _, err := errorOutput.Seek(0, io.SeekStart); err != nil {
					testContext.Fatal(err)
				}
				var reply struct {
					Error string `json:"error"`
					Code  int    `json:"exit_code"`
				}
				if err := json.NewDecoder(errorOutput).Decode(&reply); err != nil {
					testContext.Fatal(err)
				}
				if status != scenario.wantCode || reply.Code != scenario.wantCode || calls != scenario.wantCalls || output.Len() != 0 {
					testContext.Fatalf("status=%d stderr=%+v calls=%d stdout=%q", status, reply, calls, output.String())
				}
				if status == 7 && reply.Error != "network_error" || status == 130 && reply.Error != "interrupted" || status == 8 && !strings.HasPrefix(reply.Error, "write_outcome_unknown_") {
					testContext.Fatalf("incorrect error classification: %+v", reply)
				}
			})
		})
	}
}
