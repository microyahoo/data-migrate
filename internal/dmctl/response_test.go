package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNoContentResponseExitCodes(testContext *testing.T) {
	for _, scenario := range []struct {
		args     string
		wantCode int
	}{
		{"workers list", 6},
		{"regions list", 6},
		{"remote fs stat --fs source: --region aliyun", 6},
		{"tasks list", 6},
		{"task shard progress-batch --shard-id shard-1", 6},
		{"tasks create --name demo --source src: --destination dst: --yes", 8},
		{"tasks stop --task-id task-1 --yes", 8},
		{"tasks create --name fixture --source source: --destination dest: --priority 10 --yes", 8},
		{"tasks visibility --task-id task-1 --public=false --yes", 8},
		{"tasks delete --task-id task-1 --yes", 0},
		{"workers delete --worker-id worker-1 --yes", 0},
		{"regions delete --region-id region-1 --yes", 0},
		{"remotes delete --remote-id remote-1 --yes", 0},
	} {
		testContext.Run(scenario.args, func(testContext *testing.T) {
			var output bytes.Buffer
			errorOutput, err := os.Create(filepath.Join(testContext.TempDir(), "stderr"))
			if err != nil {
				testContext.Fatal(err)
			}
			defer errorOutput.Close()
			client := newHTTP()
			calls := 0
			client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				calls++
				return &http.Response{StatusCode: http.StatusNoContent, Header: make(http.Header), Body: http.NoBody}, nil
			})
			app := application{store: testStore(testContext), http: client, out: &output, errOut: errorOutput}
			args := append(strings.Fields(scenario.args), "--token=fixture-token", "-o=json")
			status := app.execute(context.Background(), args)
			if status != scenario.wantCode || calls != 1 {
				testContext.Fatalf("status=%d want=%d calls=%d stdout=%q", status, scenario.wantCode, calls, output.String())
			}
			if _, err := errorOutput.Seek(0, io.SeekStart); err != nil {
				testContext.Fatal(err)
			}
			if status == 0 {
				if strings.TrimSpace(output.String()) != `{"acknowledged":true}` {
					testContext.Fatalf("missing deletion acknowledgment: %q", output.String())
				}
				errorData, err := io.ReadAll(errorOutput)
				if err != nil || len(errorData) != 0 {
					testContext.Fatalf("unexpected deletion error: %q err=%v", errorData, err)
				}
				return
			}
			var reply struct {
				Error string `json:"error"`
				Code  int    `json:"exit_code"`
			}
			if err := json.NewDecoder(errorOutput).Decode(&reply); err != nil {
				testContext.Fatal(err)
			}
			wantError := "unexpected_no_content"
			if scenario.wantCode == 8 {
				wantError = "write_outcome_unknown_" + wantError
			}
			if reply.Code != scenario.wantCode || reply.Error != wantError || output.Len() != 0 {
				testContext.Fatalf("stderr=%+v stdout=%q", reply, output.String())
			}
		})
	}
}
