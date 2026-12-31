package rcloneclient

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestProgressObservationValidity(t *testing.T) {
	for _, test := range []struct {
		name, body, phase string
		valid             bool
	}{
		{"missing", `{"bytes":0,"checks":0}`, "transferring", false},
		{"zero", `{"speed":0,"bytes":0}`, "transferring", true},
		{"checking", `{"speed":0,"checking":[{"name":"file"}]}`, "verifying", true},
		{"mixed", `{"speed":12,"checking":[{"name":"file"}],"transferring":[{"name":"another"}]}`, "transferring", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				if request.URL.Path != "/core/stats" {
					t.Errorf("unexpected path %s", request.URL.Path)
				}
				_, _ = writer.Write([]byte(test.body))
			}))
			defer server.Close()
			progress, err := New(server.URL, "", "").Progress(context.Background(), "attempt")
			if err != nil {
				t.Fatal(err)
			}
			if progress.SpeedValid != test.valid || progress.ObservationPhase != test.phase {
				t.Fatalf("unexpected progress: %+v", progress)
			}
		})
	}
}
