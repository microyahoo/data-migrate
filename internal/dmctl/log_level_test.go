package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestLogLevelSetRejectsUnsupportedLevel(t *testing.T) {
	app := application{store: testStore(t), out: io.Discard}
	root := app.root()
	root.SetArgs([]string{"log-level", "set", "--level=panic", "--token=fixture-token"})
	err := root.ExecuteContext(context.Background())
	if err == nil || code(err) != 2 || !strings.Contains(err.Error(), "unsupported_log_level") {
		t.Fatalf("err = %v, want unsupported level", err)
	}
}

func TestLogLevelSetSendsRequestedLevel(t *testing.T) {
	client := newHTTP()
	var body []byte
	client.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.Method != http.MethodPut || request.URL.EscapedPath() != "/api/admin/log-level" ||
			request.Header.Get("Authorization") != "Bearer fixture-token" {
			t.Fatalf("unexpected request: %s %s", request.Method, request.URL)
		}
		var err error
		body, err = io.ReadAll(request.Body)
		if err != nil {
			t.Fatal(err)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(`{"previous":"info","level":"debug"}`)),
		}, nil
	})
	var output bytes.Buffer
	app := application{store: testStore(t), http: client, out: &output}
	root := app.root()
	root.SetArgs([]string{"log-level", "set", "--level=debug", "--yes", "--token=fixture-token", "-o=json"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	if string(body) != `{"level":"debug"}` {
		t.Fatalf("body = %s", body)
	}
	var got map[string]string
	if err := json.Unmarshal(output.Bytes(), &got); err != nil || got["previous"] != "info" || got["level"] != "debug" {
		t.Fatalf("output = %s, err=%v", output.String(), err)
	}
}
