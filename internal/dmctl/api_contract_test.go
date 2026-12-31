package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/agentcontract"
	serverapi "github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

type manifestFixtureAgent struct{}

func (manifestFixtureAgent) Execute(_ context.Context, _ string, _ string, commandType string, command *agentv1.Command) (store.AgentCommandOutcome, error) {
	request := command.GetSplitManifest()
	if commandType != "split_manifest" || request == nil {
		return store.AgentCommandOutcome{}, fmt.Errorf("unexpected fixture Agent command: %s", commandType)
	}
	root := "MANIFEST:.dataflux/" + request.TaskId + "/" + request.ManifestVersion + "/"
	data, err := json.Marshal(&agentv1.ManifestSplitResult{
		ManifestVersion: request.ManifestVersion,
		TotalLines:      2,
		Shards:          []*agentv1.ManifestShard{{Path: root + "part-000001.txt", Lines: 2}},
		CommitMarker:    root + "_COMMITTED.json",
	})
	return store.AgentCommandOutcome{Status: agentcontract.CommandCompleted, Complete: true, ResultType: commandType, ResultData: data}, err
}

func manifestAPIClient(testContext *testing.T, executors ...serverapi.AgentCommandExecutor) (*http.Client, store.Store, *[]int) {
	testContext.Helper()
	memory := store.NewMemory()
	for _, remote := range []struct{ name, kind string }{{"source", "local"}, {"dest", "s3"}, {"SOURCE", "local"}, {"DEST", "s3"}, {"MANIFEST", "s3"}} {
		if err := memory.CreateRemote(&model.Remote{ID: remote.name, Name: remote.name, Type: remote.kind}); err != nil {
			testContext.Fatal(err)
		}
	}
	server := serverapi.NewServer(memory, scheduler.New(memory), nil, nil, nil)
	// Every uploaded manifest needs a capable Agent before its body is read, so
	// the fixture registers one even when the test does not provide an executor.
	if err := memory.RegisterWorker(&model.Worker{
		ID: "fixture-worker", Region: "aliyun", Status: model.WorkerStatusOnline,
		ConnectionState: "connected", SchedulingState: "enabled", HealthState: "healthy",
		AgentCapabilities: []string{"split_manifest", agentcontract.ManifestUploadFetchCapability},
	}); err != nil {
		testContext.Fatal(err)
	}
	if len(executors) > 0 {
		server.AgentCommands = executors[0]
	} else {
		// Uploaded manifests are split on an Agent now; without an executor the
		// import cannot proceed.
		server.AgentCommands = manifestFixtureAgent{}
	}
	server.UploadTempDir = testContext.TempDir()
	router := server.Routes()
	client := newHTTP()
	statuses := []int{}
	client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.URL.Host != "dataflux.example.com" || !strings.HasPrefix(request.URL.Path, "/api/tasks/") {
			testContext.Errorf("unexpected contract request: %s %s", request.Method, request.URL)
		}
		user := &auth.User{Username: "fixture-user", IsAdmin: true}
		request = request.WithContext(auth.WithUser(request.Context(), user))
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, request)
		statuses = append(statuses, recorder.Code)
		return recorder.Result(), nil
	})
	return client, memory, &statuses
}

func TestDocumentedManifestExamplesAgainstAPI(testContext *testing.T) {
	directory := os.Getenv("DMCTL_SKILL_DIR")
	if directory == "" {
		testContext.Skip("set DMCTL_SKILL_DIR to validate the separately checked-out Skill")
	}
	document, err := skillCommandsDocument(directory)
	if err != nil {
		testContext.Fatal(err)
	}
	pattern := regexp.MustCompile("(?m)dmctl tasks? create [^`\r\n]*--manifest-source[^`\r\n]*")
	data, err := os.ReadFile(document)
	if err != nil {
		testContext.Fatal(err)
	}
	commands := pattern.FindAllString(string(data), -1)
	if len(commands) == 0 {
		testContext.Fatalf("no manifest example found in %s", document)
	}
	for _, example := range commands {
		testContext.Run(document+"/"+example, func(testContext *testing.T) {
			client, memory, statuses := manifestAPIClient(testContext, manifestFixtureAgent{})
			var output bytes.Buffer
			app := application{store: remoteTestStore(testContext), http: client, out: &output}
			root := app.root()
			root.SetArgs(append(strings.Fields(example)[1:], "--token=fixture-token"))
			if err := root.ExecuteContext(context.Background()); err != nil {
				testContext.Fatalf("documented manifest example failed against actual API: %v; statuses=%v output=%s", err, *statuses, output.String())
			}
			var result struct {
				TaskID string `json:"task_id"`
			}
			if json.Unmarshal(output.Bytes(), &result) != nil {
				testContext.Fatalf("invalid task output: %s", output.String())
			}
			persisted, found := memory.GetTask(result.TaskID)
			if len(*statuses) != 3 || (*statuses)[0] != http.StatusCreated || (*statuses)[2] != http.StatusAccepted || !found || !persisted.ManifestMode {
				testContext.Fatalf("incorrect manifest persistence: statuses=%v task=%+v", *statuses, persisted)
			}
			deadline := time.Now().Add(5 * time.Second)
			for persisted.ManifestState == model.ManifestStateListing && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
				persisted, _ = memory.GetTask(result.TaskID)
			}
			if persisted.ManifestLines != 2 || persisted.ManifestShards != 1 {
				testContext.Fatalf("documented manifest did not finish importing: %+v", persisted)
			}
		})
	}
}

func TestManifestCreationAgainstAPI(testContext *testing.T) {
	for _, kind := range []string{"sync", "landing"} {
		for _, filterType := range []string{"file_list", "dir_list"} {
			for _, input := range []string{"flags", "yaml", "json"} {
				testContext.Run(kind+"/"+filterType+"/"+input, func(testContext *testing.T) {
					client, memory, statuses := manifestAPIClient(testContext)
					var output bytes.Buffer
					app := application{store: remoteTestStore(testContext), http: client, out: &output}
					root := app.root()
					args := []string{"tasks", "create", "--type", kind, "--yes", "--token=fixture-token", "-o=json"}
					manifest := filepath.Join(testContext.TempDir(), "paths.txt")
					if err := os.WriteFile(manifest, []byte("data/a\ndata/b\n"), 0600); err != nil {
						testContext.Fatal(err)
					}
					args = append(args, "--manifest-file", manifest, "--list-type", strings.TrimSuffix(filterType, "_list"))
					if input != "flags" {
						file := filepath.Join(testContext.TempDir(), "task."+input)
						content := "name: fixture\nsource_fs: 'source:'\ndestination_fs: 'dest:'\nfilter_type: " + filterType + "\n"
						if input == "json" {
							content = `{"name":"fixture","source_fs":"source:","destination_fs":"dest:","filter_type":"` + filterType + `"}`
						}
						if err := os.WriteFile(file, []byte(content), 0600); err != nil {
							testContext.Fatal(err)
						}
						args = append(args, "--file", file)
					} else {
						args = append(args, "--name", "fixture", "--source", "source:", "--destination", "dest:", "--filter-type", filterType)
					}
					root.SetArgs(args)
					err := root.ExecuteContext(context.Background())
					var result struct {
						TaskID string `json:"task_id"`
					}
					if err != nil || json.Unmarshal(output.Bytes(), &result) != nil || len(*statuses) != 3 || (*statuses)[0] != http.StatusCreated || (*statuses)[2] != http.StatusAccepted {
						testContext.Fatalf("err=%v statuses=%v output=%q", err, *statuses, output.String())
					}
					persisted, found := memory.GetTask(result.TaskID)
					if !found || persisted.TaskType != model.TaskType(kind) || string(persisted.FilterType) != filterType || !persisted.ManifestMode {
						testContext.Fatalf("incorrect persisted task: %+v", persisted)
					}
					deadline := time.Now().Add(5 * time.Second)
					for persisted.Status == model.TaskStatusImporting && time.Now().Before(deadline) {
						time.Sleep(10 * time.Millisecond)
						persisted, _ = memory.GetTask(result.TaskID)
					}
					if persisted.Status != model.TaskStatusRunning || persisted.ManifestLines != 2 {
						testContext.Fatalf("manifest did not finish importing: %+v", persisted)
					}
				})
			}
		}
	}
}

func TestManifestMissingFilterRejectedByCLIAndAPI(testContext *testing.T) {
	client, memory, statuses := manifestAPIClient(testContext)
	app := application{store: remoteTestStore(testContext), http: client, out: io.Discard}
	root := app.root()
	root.SetArgs([]string{"tasks", "create", "--name", "invalid-manifest", "--source", "source:", "--destination", "dest:", "--manifest-source", "source:paths.txt", "--region", "aliyun", "--yes", "--token=fixture-token"})
	err := root.ExecuteContext(context.Background())
	if err == nil || code(err) != 2 || len(*statuses) != 0 || len(memory.ListTasks()) != 0 {
		testContext.Fatalf("CLI accepted an invalid manifest: err=%v statuses=%v", err, *statuses)
	}
	apiClient := api{client, environmentServer("prod")}
	_, err = apiClient.request(context.Background(), http.MethodPost, "/api/tasks/sync", "fixture-token", record{"name": "invalid-manifest", "source_fs": "source:", "destination_fs": "dest:", "manifest_mode": true}, true)
	if err == nil || code(err) != 5 || len(*statuses) != 1 || (*statuses)[0] != http.StatusBadRequest || len(memory.ListTasks()) != 0 {
		testContext.Fatalf("API contract changed: err=%v statuses=%v", err, *statuses)
	}
}
