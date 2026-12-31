package dmctl

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	serverapi "github.com/microyahoo/dataflux/internal/api"
	"github.com/microyahoo/dataflux/internal/auth"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
)

func TestRemoteInputTypesAgainstAPI(testContext *testing.T) {
	for _, scenario := range []struct {
		name, body string
		valid      bool
		allowBob   bool
	}{
		{"null user", `{"allowed_users":[null]}`, false, false},
		{"blank YAML user", "allowed_users:\n  -\n", false, false},
		{"mixed null user", `{"allowed_users":["alice",null]}`, false, false},
		{"numeric user", `{"allowed_users":[123]}`, false, false},
		{"boolean user", `{"allowed_users":[true]}`, false, false},
		{"object user", `{"allowed_users":[{}]}`, false, false},
		{"null mount", `{"mount_points":[null]}`, false, false},
		{"mixed null mount", `{"mount_points":["/data",null]}`, false, false},
		{"null param", `{"params":{"dm_region":"aliyun","root":null}}`, false, false},
		{"blank YAML param", "params:\n  dm_region: aliyun\n  root:\n", false, false},
		{"numeric param", `{"params":{"dm_region":"aliyun","port":22}}`, false, false},
		{"boolean param", `{"params":{"dm_region":"aliyun","sftp_enabled":true}}`, false, false},
		{"nested param", `{"params":{"dm_region":"aliyun","root":{}}}`, false, false},
		{"null list", `{"allowed_users":null}`, false, false},
		{"object list", `{"allowed_users":{}}`, false, false},
		{"array params", `{"params":[]}`, false, false},
		{"numeric name", `{"name":123}`, false, false},
		{"redacted param", `{"params":{"dm_region":"aliyun","password":"[REDACTED]"}}`, false, false},
		{"clear JSON allow-list", `{"allowed_users":[]}`, true, true},
		{"clear YAML allow-list", "allowed_users: []\n", true, true},
		{"replace allow-list", `{"allowed_users":["alice","bob"]}`, true, true},
		{"omitted allow-list", `{"name":"renamed"}`, true, false},
		{"string params", `{"params":{"dm_region":"aliyun","root":""}}`, true, false},
	} {
		testContext.Run(scenario.name, func(testContext *testing.T) {
			memory := store.NewMemory()
			if err := memory.CreateRemote(&model.Remote{
				ID: "remote-1", Name: "fixture-local", Type: "local", Params: map[string]string{"dm_region": "aliyun"},
				MountPoints: []string{"/data"}, AllowedUsers: []string{"alice"},
			}); err != nil {
				testContext.Fatal(err)
			}
			before, _ := memory.GetRemote("remote-1")
			router := serverapi.NewServer(memory, scheduler.New(memory), nil, nil, nil).Routes()
			bobStatus := func() int {
				request := httptest.NewRequest(http.MethodGet, "/api/remotes/remote-1", nil)
				request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "bob"}))
				recorder := httptest.NewRecorder()
				router.ServeHTTP(recorder, request)
				return recorder.Code
			}
			if status := bobStatus(); status != http.StatusForbidden {
				testContext.Fatalf("unexpected initial access: %d", status)
			}
			file := filepath.Join(testContext.TempDir(), "remote.yaml")
			if err := os.WriteFile(file, []byte(scenario.body), 0600); err != nil {
				testContext.Fatal(err)
			}
			var output bytes.Buffer
			client := newHTTP()
			calls := 0
			client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				calls++
				if request.Method != http.MethodPut || request.URL.Path != "/api/remotes/remote-1" || request.URL.Host != "dataflux.example.com" {
					testContext.Fatalf("unexpected request: %s %s", request.Method, request.URL)
				}
				request = request.WithContext(auth.WithUser(request.Context(), &auth.User{Username: "admin", IsAdmin: true}))
				recorder := httptest.NewRecorder()
				router.ServeHTTP(recorder, request)
				return recorder.Result(), nil
			})
			app := application{store: remoteTestStore(testContext), http: client, out: &output}
			command := app.root()
			command.SetArgs([]string{"remotes", "update", "--remote-id", "remote-1", "--file", file, "--yes", "--token=fixture-token", "-o=json"})
			err := command.ExecuteContext(context.Background())
			after, found := memory.GetRemote("remote-1")
			if !found {
				testContext.Fatal("remote disappeared")
			}
			if scenario.valid {
				if err != nil || calls != 1 || output.Len() == 0 {
					testContext.Fatalf("valid input rejected: err=%v calls=%d stdout=%q", err, calls, output.String())
				}
			} else if err == nil || code(err) != 2 || calls != 0 || output.Len() != 0 || !reflect.DeepEqual(before, after) {
				testContext.Fatalf("invalid input reached API or changed remote: err=%v calls=%d stdout=%q", err, calls, output.String())
			}
			wantStatus := http.StatusForbidden
			if scenario.allowBob {
				wantStatus = http.StatusOK
			}
			if status := bobStatus(); status != wantStatus {
				testContext.Fatalf("unexpected resulting access: got=%d want=%d", status, wantStatus)
			}
		})
	}
}
