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
	"testing"
)

func inputCommandArgs(operation, path string) []string {
	var args []string
	switch operation {
	case "task":
		args = []string{"tasks", "create"}
	case "remote":
		args = []string{"remotes", "create"}
	case "upload":
		return []string{"tasks", "create", "--name", "fixture", "--source", "src:", "--destination", "dst:", "--manifest-file", path, "--list-type", "file", "--yes", "--token=fixture-token", "-o=json"}
	}
	return append(args, "--file", path, "--yes", "--token=fixture-token", "-o=json")
}

func TestRegularInput(testContext *testing.T) {
	directory := testContext.TempDir()
	path := filepath.Join(directory, "request.yaml")
	content := "name: fixture\n"
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		testContext.Fatal(err)
	}
	file, info, err := openRegularInput(context.Background(), path)
	if err != nil {
		testContext.Fatal(err)
	}
	defer file.Close()
	data, err := io.ReadAll(file)
	if err != nil || string(data) != content || info.Size() != int64(len(content)) {
		testContext.Fatalf("invalid regular input: %q %v", data, err)
	}
	for _, invalid := range []string{directory, filepath.Join(directory, "missing")} {
		file, _, err := openRegularInput(context.Background(), invalid)
		if err == nil || code(err) != 2 || file != nil {
			testContext.Fatalf("invalid input accepted: file=%v err=%v", file, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	file, _, err = openRegularInput(ctx, path)
	if !errors.Is(err, context.Canceled) || file != nil {
		testContext.Fatalf("canceled input opened: file=%v err=%v", file, err)
	}
}

func TestInputCancellationExitCode(testContext *testing.T) {
	for _, operation := range []string{"task", "remote", "upload"} {
		testContext.Run(operation, func(testContext *testing.T) {
			path := filepath.Join(testContext.TempDir(), "request.yaml")
			if err := os.WriteFile(path, []byte("name: fixture\n"), 0600); err != nil {
				testContext.Fatal(err)
			}
			stderr, err := os.Create(filepath.Join(testContext.TempDir(), "stderr"))
			if err != nil {
				testContext.Fatal(err)
			}
			defer stderr.Close()
			var stdout bytes.Buffer
			app := application{store: testStore(testContext), http: newHTTP(), out: &stdout, errOut: stderr}
			app.http.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
				testContext.Error("canceled input reached HTTP")
				return nil, errors.New("unexpected request")
			})
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			status := app.execute(ctx, inputCommandArgs(operation, path))
			if _, err := stderr.Seek(0, io.SeekStart); err != nil {
				testContext.Fatal(err)
			}
			var reply struct {
				Error string `json:"error"`
				Code  int    `json:"exit_code"`
			}
			if err := json.NewDecoder(stderr).Decode(&reply); err != nil {
				testContext.Fatal(err)
			}
			if status != 130 || reply.Code != 130 || reply.Error != "interrupted" || stdout.Len() != 0 {
				testContext.Fatalf("status=%d stderr=%+v stdout=%q", status, reply, stdout.String())
			}
		})
	}
}
