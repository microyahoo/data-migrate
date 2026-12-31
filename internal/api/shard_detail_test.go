package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestShardDetailVisibilityAndBoundedResponse(t *testing.T) {
	for _, scenario := range []struct {
		name   string
		user   *auth.User
		public bool
		share  string
		status int
	}{
		{"owner", &auth.User{Username: "owner"}, false, "", 200},
		{"admin", &auth.User{Username: "admin", IsAdmin: true}, false, "", 200},
		{"private", &auth.User{Username: "other"}, false, "", 404},
		{"public", &auth.User{Username: "other"}, true, "", 200},
		{"shared", &auth.User{Username: "other"}, false, "read-token", 200},
		{"bad-share", &auth.User{Username: "other"}, false, "wrong-token", 404},
		{"anonymous", nil, true, "read-token", 401},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			memory := store.NewMemory()
			task := &model.Task{ID: "task-detail", Owner: "owner", TaskType: model.TaskTypeSync, IsPublic: scenario.public, ShareToken: "read-token", SourceFS: "source:", DestinationFS: "dest:"}
			if err := memory.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			shard := &model.Shard{ID: "shard-detail", TaskID: task.ID, Status: model.ShardStatusFailed, WorkerID: "worker-1", AttemptID: "attempt-1", Paths: []string{"never-return-inline-file"}, Dirs: []string{"never-return-inline-dir"}, LastError: "copy failed password=hidden-value", ErrorDetail: map[string]any{"user_message": "copy failed", "technical_message": "password=hidden-value", "access_token": "hidden-value"}}
			if err := memory.CreateShard(shard); err != nil {
				t.Fatal(err)
			}
			router := NewServer(memory, scheduler.New(memory), nil, nil, nil).Routes()
			request := httptest.NewRequest(http.MethodGet, "/api/shards/"+shard.ID+"?share="+scenario.share, nil)
			if scenario.user != nil {
				request = request.WithContext(auth.WithUser(request.Context(), scenario.user))
			}
			recorder := httptest.NewRecorder()
			router.ServeHTTP(recorder, request)
			if recorder.Code != scenario.status {
				t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
			}
			if scenario.status != http.StatusOK {
				return
			}
			var result map[string]any
			if err := json.Unmarshal(recorder.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if result["id"] != shard.ID || result["task_id"] != task.ID || result["attempt_id"] != shard.AttemptID || result["error_detail"] == nil {
				t.Fatalf("missing detail: %#v", result)
			}
			for _, hidden := range []string{"never-return-inline", "hidden-value", "access_token", "read-token"} {
				if strings.Contains(recorder.Body.String(), hidden) {
					t.Fatalf("unexpected data %s in %s", hidden, recorder.Body.String())
				}
			}
			persisted, _ := memory.GetShard(shard.ID)
			if len(persisted.Paths) != 1 || len(persisted.Dirs) != 1 || persisted.ErrorDetail["access_token"] != "hidden-value" {
				t.Fatal("detail read mutated stored shard")
			}
			missing := httptest.NewRecorder()
			router.ServeHTTP(missing, httptest.NewRequest(http.MethodGet, "/api/shards/missing", nil).WithContext(request.Context()))
			if missing.Code != http.StatusNotFound {
				t.Fatalf("missing shard status=%d", missing.Code)
			}
		})
	}
}
