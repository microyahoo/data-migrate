package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	serverapi "github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

type truncatingUploadBody struct {
	io.ReadCloser
	path    string
	read    int
	changed bool
}

func (body *truncatingUploadBody) Read(buffer []byte) (int, error) {
	if len(buffer) > 1024 {
		buffer = buffer[:1024]
	}
	count, err := body.ReadCloser.Read(buffer)
	body.read += count
	if !body.changed && body.read >= 16<<10 {
		body.changed = true
		if err := os.Truncate(body.path, 0); err != nil {
			return count, err
		}
	}
	return count, err
}

func TestManifestUploadFileChangesAgainstAPI(testContext *testing.T) {
	for _, scenario := range []string{"unchanged", "preflight-truncated", "preflight-grown", "preflight-modified", "upload-truncated"} {
		testContext.Run(scenario, func(testContext *testing.T) {
			directory := testContext.TempDir()
			manifest := filepath.Join(directory, "manifest.txt")
			content := "first.txt\nsecond.txt\n"
			if scenario == "upload-truncated" {
				content = strings.Repeat("first.txt\n", 4096) + "second.txt\n"
			}
			if err := os.WriteFile(manifest, []byte(content), 0600); err != nil {
				testContext.Fatal(err)
			}
			memory := store.NewMemory()
			for _, remote := range []string{"source", "dest"} {
				if err := memory.CreateRemote(&model.Remote{ID: remote, Name: remote, Type: "local"}); err != nil {
					testContext.Fatal(err)
				}
			}
			server := serverapi.NewServer(memory, scheduler.New(memory), nil, nil, nil)
			server.AgentCommands = manifestFixtureAgent{}
			// Uploads are handed to a capable Agent before the body is read.
			if err := memory.RegisterWorker(&model.Worker{
				ID: "fixture-worker", Status: model.WorkerStatusOnline,
				ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
				AgentCapabilities: []string{agentcontract.ManifestUploadFetchCapability},
			}); err != nil {
				testContext.Fatal(err)
			}
			server.UploadTempDir = filepath.Join(directory, "uploads")
			router := server.Routes()
			postStatuses := make(chan int, 3)
			httpServer := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				if request.Method == http.MethodGet {
					var err error
					switch scenario {
					case "preflight-truncated":
						err = os.Truncate(manifest, int64(len("first.txt\n")))
					case "preflight-grown":
						err = os.Truncate(manifest, int64(len(content)+1))
					case "preflight-modified":
						info, statErr := os.Stat(manifest)
						err = statErr
						if err == nil {
							changedAt := info.ModTime().Add(time.Second)
							err = os.Chtimes(manifest, changedAt, changedAt)
						}
					}
					if err != nil {
						testContext.Error(err)
						http.Error(writer, "fixture file change failed", http.StatusInternalServerError)
						return
					}
				}
				request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "fixture-user", IsAdmin: true}))
				recorder := httptest.NewRecorder()
				router.ServeHTTP(recorder, request)
				if strings.HasSuffix(request.URL.Path, "/paths-file") {
					postStatuses <- recorder.Code
				}
				for name, values := range recorder.Header() {
					writer.Header()[name] = values
				}
				writer.WriteHeader(recorder.Code)
				writer.Write(recorder.Body.Bytes())
			}))
			defer httpServer.Close()
			client := environmentHTTP(testContext, httpServer)
			transport := client.Transport
			var reads, writes atomic.Int32
			client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				if request.Method == http.MethodPost {
					writes.Add(1)
					if scenario == "upload-truncated" && strings.HasSuffix(request.URL.Path, "/paths-file") {
						request.Body = &truncatingUploadBody{ReadCloser: request.Body, path: manifest}
					}
				} else {
					reads.Add(1)
				}
				return transport.RoundTrip(request)
			})
			errorPath := filepath.Join(directory, "stderr")
			errorOutput, err := os.Create(errorPath)
			if err != nil {
				testContext.Fatal(err)
			}
			defer errorOutput.Close()
			var output bytes.Buffer
			app := application{store: remoteTestStore(testContext), http: client, out: &output, errOut: errorOutput}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			exitCode := app.execute(ctx, []string{"tasks", "create", "--name", "fixture", "--source", "source:", "--destination", "dest:", "--manifest-file", manifest, "--list-type", "file", "--timeout=5s", "--yes", "--token=fixture-token", "-o=json"})
			var result record
			if err := json.Unmarshal(output.Bytes(), &result); err != nil {
				testContext.Fatalf("invalid result: %s: %v", output.String(), err)
			}
			taskID, _ := result["task_id"].(string)
			if taskID == "" {
				testContext.Fatalf("missing created task ID: %s", output.String())
			}
			if reads.Load() != 1 {
				testContext.Fatalf("preflight calls=%d", reads.Load())
			}
			if strings.HasPrefix(scenario, "preflight-") {
				stderr, err := os.ReadFile(errorPath)
				if err != nil || exitCode != 8 || writes.Load() != 1 || result["created"] != true || result["error"] != "manifest_file_changed" {
					testContext.Fatalf("exit=%d writes=%d output=%q stderr=%s err=%v", exitCode, writes.Load(), output.String(), stderr, err)
				}
			} else {
				if writes.Load() != 2 {
					testContext.Fatalf("upload calls=%d", writes.Load())
				}
				select {
				case status := <-postStatuses:
					if scenario == "unchanged" {
						if exitCode != 0 || status != http.StatusAccepted || !strings.Contains(output.String(), "importing") {
							testContext.Fatalf("exit=%d status=%d output=%q", exitCode, status, output.String())
						}
					} else if exitCode != 8 || status != http.StatusBadRequest || result["created"] != true {
						testContext.Fatalf("truncated upload accepted: exit=%d status=%d output=%q", exitCode, status, output.String())
					}
				case <-ctx.Done():
					testContext.Fatal("upload handler did not finish")
				}
			}
			if scenario == "unchanged" {
				for {
					persisted, _ := memory.GetTask(taskID)
					if persisted.Status != model.TaskStatusImporting {
						if persisted.Status != model.TaskStatusRunning || persisted.ManifestLines != 2 {
							testContext.Fatalf("incomplete manifest import: %+v", persisted)
						}
						break
					}
					select {
					case <-ctx.Done():
						testContext.Fatal("manifest import did not finish")
					case <-time.After(10 * time.Millisecond):
					}
				}
			} else {
				persisted, _ := memory.GetTask(taskID)
				shards := memory.ListShardsByTask(taskID)
				wantStatus := model.TaskStatusImporting
				if scenario == "upload-truncated" {
					// A truncated upload body marks the import failed (9dccd20).
					// A task whose upload never started (preflight-*) stays
					// importing so the client can retry the upload.
					wantStatus = model.TaskStatusFailed
				}
				if persisted.Status != wantStatus || persisted.ManifestLines != 0 || len(shards) != 0 {
					testContext.Fatalf("rejected upload changed task state: task=%+v shards=%+v", persisted, shards)
				}
				if scenario == "upload-truncated" &&
					!strings.Contains(persisted.LastError, "read upload") &&
					!strings.Contains(persisted.LastError, "unexpected EOF") {
					testContext.Fatalf("last_error=%q, want the form-read error", persisted.LastError)
				}
			}
		})
	}
}
