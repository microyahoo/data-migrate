package monitoring

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestNetworkLimitSkipsRangeRequest(t *testing.T) {
	var ranges atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/query_range" {
			ranges.Add(1)
			http.Error(w, "unexpected range query", http.StatusBadGateway)
			return
		}
		io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[60,"130"]}]}}`)
	}))
	defer backend.Close()
	client := NewClient(backend.URL, "test", time.Minute)
	_, err := client.WorkerHistory(context.Background(), "worker", "network-bytes", "", 60, 120)
	if !errors.Is(err, ErrChooseInterface) || ranges.Load() != 0 {
		t.Fatalf("error %v, range queries %d", err, ranges.Load())
	}
}
