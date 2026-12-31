package dmctl

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (roundTrip roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return roundTrip(request)
}

func TestProgressResponseContract(testContext *testing.T) {
	minimal := `{"bytes_done":12,"transfers":3,"speed":4.5}`
	for _, test := range []struct {
		name, body string
		valid      bool
	}{
		{"minimal", minimal, true},
		{"full", `{"bytes_done":12,"bytes_total":20,"transfers":3,"total_transfers":4,"speed":4.5,"checks":0,"errors":0,"eta":2}`, true},
		{"exact byte limit", minimal + strings.Repeat(" ", (16<<10)-len(minimal)), true},
		{"over byte limit", minimal + strings.Repeat(" ", (16<<10)+1-len(minimal)), false},
		{"unknown collection", `{"bytes_done":12,"transfers":3,"speed":4.5,"attempts":["secret"]}`, false},
		{"unknown object", `{"bytes_done":12,"transfers":3,"speed":4.5,"details":{"paths":[]}}`, false},
		{"unknown scalar", `{"bytes_done":12,"transfers":3,"speed":4.5,"new_field":1}`, false},
		{"collection in scalar", `{"bytes_done":12,"transfers":3,"speed":4.5,"checks":[]}`, false},
		{"transferring null", `{"bytes_done":12,"transfers":3,"speed":4.5,"transferring":null}`, false},
		{"missing", `{"bytes_done":12,"speed":4.5}`, false},
		{"null", `null`, false},
		{"null required field", `{"bytes_done":null,"transfers":3,"speed":4.5}`, false},
		{"negative bytes", `{"bytes_done":-1,"transfers":3,"speed":4.5}`, false},
		{"negative transfers", `{"bytes_done":12,"transfers":-1,"speed":4.5}`, false},
		{"negative speed", `{"bytes_done":12,"transfers":3,"speed":-1}`, false},
		{"overflow", `{"bytes_done":9223372036854775808,"transfers":3,"speed":4.5}`, false},
		{"trailing JSON", minimal + `{}`, false},
	} {
		testContext.Run(test.name, func(testContext *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				io.WriteString(writer, test.body)
			}))
			defer server.Close()
			client := api{server.Client(), server.URL}
			result, err := client.progress(context.Background(), "test-token", "known-shard")
			if test.valid {
				if err != nil || len(result) != 4 || result["bytes_done"] != int64(12) || result["shard_id"] != "known-shard" {
					testContext.Fatalf("invalid result: %v", err)
				}
			} else if err == nil || code(err) != 6 || result != nil {
				testContext.Fatalf("unsupported response accepted: %v", err)
			}
		})
	}
}

func TestExplicitInvalidTokenDoesNotLoadConfig(testContext *testing.T) {
	home := testContext.TempDir()
	testContext.Setenv("HOME", home)
	testContext.Setenv("USERPROFILE", home)
	for _, token := range []string{"", " ", "token\r\nInjected: value"} {
		app := application{out: io.Discard}
		root := app.root()
		root.SilenceErrors = true
		root.SetArgs([]string{"whoami", "--token=" + token})
		if err := root.ExecuteContext(context.Background()); err == nil || code(err) != 2 || err.Error() != "invalid_token" {
			testContext.Fatalf("invalid explicit token used another credential: %v", err)
		}
	}
	if _, err := os.Stat(filepath.Join(home, ".dmctl")); !os.IsNotExist(err) {
		testContext.Fatal("invalid token accessed config")
	}
}

func TestTransportRetryBoundaries(testContext *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		testContext.Run(method, func(testContext *testing.T) {
			calls := 0
			client := api{newHTTP(), "https://example.invalid"}
			client.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
				calls++
				return nil, errors.New("sensitive transport detail")
			})
			err := client.call(context.Background(), method, "/known", "test-token", nil, 100, new(record))
			want := 1
			if method == http.MethodGet {
				want = 3
			}
			if err == nil || err.Error() != "network_error" || code(err) != 7 || calls != want {
				testContext.Fatalf("calls=%d error=%v", calls, err)
			}
		})
	}
}

func TestResponseReadBound(testContext *testing.T) {
	body := bytes.NewBufferString(strings.Repeat("x", 1000))
	client := api{newHTTP(), "https://example.invalid"}
	client.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(body), Header: make(http.Header)}, nil
	})
	err := client.call(context.Background(), http.MethodGet, "/known", "test-token", nil, 100, new(record))
	if err == nil || err.Error() != "response_too_large" || body.Len() != 899 {
		testContext.Fatalf("unbounded read: remaining=%d error=%v", body.Len(), err)
	}
}
