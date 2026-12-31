package monitoring

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

func TestServerHistoryVictoriaMetrics(t *testing.T) {
	base := os.Getenv("DATAFLUX_TEST_VM_URL")
	if base == "" {
		t.Skip("DATAFLUX_TEST_VM_URL is not set")
	}
	cluster := fmt.Sprintf("service-test-%d", time.Now().UnixNano())
	c := NewClient(base, cluster, time.Minute)
	at := time.Now().Unix()/60*60 - 1200
	var input strings.Builder
	for i := 0; i < 17; i++ {
		for j, pod := range []string{"p1", "p2"} {
			active := j == 0 && i < 4 || j == 1 && i >= 4
			stamp := at + int64(i)*60
			emit := func(name, labels string, value int) {
				fmt.Fprintf(&input, "%s{namespace=\"dataflux\",cluster=%q,job=\"dataflux-metrics\",instance=%q,pod=%q%s} %d %d\n", name, cluster, pod, pod, labels, value, stamp*1000)
			}
			if i == 10 {
				emit("up", "", 0)
				continue
			}
			emit("up", "", 1)
			role := 0
			if active {
				role = 1
			}
			if j == 0 {
				// Old server before the independent lease gauge was introduced.
				emit("dataflux_metrics_collector_enabled", `,collector="worker"`, role)
			} else {
				emit("dataflux_server_is_leader", "", role)
				if active {
					start := at + 230
					if i >= 8 {
						start = at + 475 // Same Pod reacquires the lease between scrapes.
					}
					emit("dataflux_server_leader_since_timestamp_seconds", "", int(start))
				}
				emit("dataflux_metrics_collector_enabled", `,collector="worker"`, 0)
			}
			if j == 1 && i >= 6 {
				rpc := `,service="test",method="Check",rpc_type="unary"`
				emit("dataflux_grpc_started_total", rpc, 1)
				emit("dataflux_grpc_messages_total", rpc+`,direction="receive"`, 1)
				emit("dataflux_grpc_message_bytes_total", rpc+`,direction="receive"`, 1048576)
				emit("dataflux_grpc_wire_bytes_total", rpc+`,direction="receive"`, 2*1048576)
				emit("dataflux_http_response_errors_total", `,stage="write",error_type="timeout"`, 1)
				for _, db := range []string{"postgres", "redis"} {
					op := fmt.Sprintf(`,database=%q,pool="test",operation="read"`, db)
					emit("dataflux_database_operations_total", op+`,result="success"`, 1)
					for _, bucket := range []string{`,le="0.1"`, `,le="+Inf"`} {
						emit("dataflux_database_operation_duration_seconds_bucket", op+bucket, 1)
						if db == "postgres" {
							emit("dataflux_database_operation_duration_seconds_bucket", `,database="postgres",pool="test",operation="acquire"`+bucket, 1)
						}
					}
					emit("dataflux_database_errors_total", fmt.Sprintf(`,database=%q,pool="test",operation="read",error_type="timeout"`, db), 1)
				}
				emit("dataflux_http_requests_total", `,route="/a",request_kind="api",method="GET",status_code="500"`, 1)
			}
			if j == 1 && i >= 8 {
				// First seen across a lease change. Its initial value is unattributable.
				emit("dataflux_http_requests_total", `,route="/a",request_kind="api",method="GET",status_code="503"`, 7)
			}
			if j == 1 && i >= 14 {
				for k := 1; k <= 6; k++ {
					emit("dataflux_http_requests_total", fmt.Sprintf(`,route="/upload/%d",request_kind="transfer",method="GET",status_code="404"`, k), k)
				}
				emit("dataflux_http_requests_total", `,route="/upload/1",request_kind="transfer",method="POST",status_code="403"`, 7)
				emit("dataflux_http_requests_total", `,route="/upload/1",request_kind="transfer",method="POST",status_code="200"`, 28)
				emit("dataflux_http_requests_total", `,route="/other",request_kind="api",method="GET",status_code="400"`, 50)
			}
			if j == 1 && i == 11 {
				emit("dataflux_http_requests_total", `,route="/a",request_kind="api",method="GET",status_code="502"`, 7)
			}
			if j == 1 && (i == 6 || i == 7) {
				emit("dataflux_grpc_connections_total", "", 60*(i-6))
			}
			// cAdvisor is scraped independently. The new primary had much
			// higher network traffic before promotion, including its baseline.
			mib := 60 * (100*min(i, 4) + max(i-4, 0))
			for _, direction := range []string{"receive", "transmit"} {
				fmt.Fprintf(&input, "container_network_%s_bytes_total{namespace=\"dataflux\",cluster=%q,pod=%q,job=\"kubelet\",metrics_path=\"/metrics/cadvisor\",interface=\"eth0\"} %d %d\n",
					direction, cluster, pod, mib*1048576, (stamp-10)*1000)
			}
			emit("go_goroutines", "", 10+j)
			if i != 5 {
				emit("dataflux_sse_subscriptions", "", i+10*j)
			}
			// Include requests still awaiting authentication even when the subscription gauge is absent.
			emit("dataflux_http_requests_in_flight", `,method="GET",route="/api/events",request_kind="stream"`, 100+i+10*j)
			emit("dataflux_http_requests_in_flight", `,method="GET",route="/api/events",request_kind="probe"`, 99)
			waits, seconds := 0, 0
			if j == 0 && i >= 3 {
				waits, seconds = 1, 1
			}
			if j == 1 && i >= 5 {
				waits, seconds = 100, 1
			}
			emit("dataflux_database_pool_waits_total", `,database="redis",pool="default"`, waits)
			emit("dataflux_database_pool_wait_duration_seconds_total", `,database="redis",pool="default"`, seconds)
			if i >= 5 {
				emit("dataflux_http_requests_total", `,route="/late",request_kind="api",method="GET",status_code="200"`, 0)
			}
			emit("dataflux_dependency_check_last_completed_timestamp_seconds", `,dependency="redis"`, int(stamp-46))
			emit("dataflux_dependency_up", `,dependency="redis"`, 0)
			emit("dataflux_dependency_check_last_completed_timestamp_seconds", `,dependency="postgres"`, int(stamp-3))
			emit("dataflux_dependency_up", `,dependency="postgres"`, 1)
			for _, metric := range []string{"k8s_container_rate_cpu_core_used_limit", "k8s_container_rate_mem_no_cache_limit"} {
				if j == 1 && (i == 4 || i == 8) {
					continue // Recording rule still contains the last term's sample.
				}
				ruleTime := stamp
				if j == 1 {
					ruleTime -= 10
				}
				for _, container := range []string{[]string{"dataflux-server", "dataflux"}[j], "sidecar"} {
					fmt.Fprintf(&input, "%s{namespace=\"dataflux\",container=%q,cluster=%q,pod=%q} %d %d\n", metric, container, cluster, pod, 20+j, ruleTime*1000)
				}
			}
			if active {
				emit("dataflux_primary_http_api_requests_in_flight", "", (i%3)+1)
			}
			emit("dataflux_http_requests_in_flight", `,route="/a",request_kind="api"`, (i%3)+1)
			for r, route := range []string{"/a", "/b"} {
				labels := fmt.Sprintf(`,route=%q,request_kind="api",method="GET",status_code="200"`, route)
				emit("dataflux_http_requests_total", labels, i*(r+1))
				emit("dataflux_http_request_duration_seconds_bucket", labels+`,le="0.1"`, i*(r+1))
				emit("dataflux_http_request_duration_seconds_bucket", labels+`,le="+Inf"`, i*(r+1))
			}
		}
	}
	resp, err := http.Post(base+"/api/v1/import/prometheus", "text/plain", strings.NewReader(input.String()))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 204 {
		t.Fatal(resp.Status)
	}
	ctx := context.Background()
	deadline := time.Now().Add(10 * time.Second)
	for {
		h, err := c.ServerHistory(ctx, "goroutines", nil, at, at+420)
		if err != nil {
			t.Fatal(err)
		}
		// VM can expose the first scrape before the rest of the import.
		if len(h.Series) > 0 && len(h.Series[0].Values) == 8 && h.Series[0].Values[7] != nil {
			vals := h.Series[0].Values
			if vals[3] == nil || *vals[3] != 10 || vals[4] == nil || *vals[4] != 11 {
				t.Fatalf("incorrect primary: %+v", vals)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("service samples unavailable")
		}
		time.Sleep(250 * time.Millisecond)
	}
	if len(ServerPanels) != 45 {
		t.Fatal(len(ServerPanels))
	}
	for _, p := range ServerPanels {
		t.Run(p.ID, func(t *testing.T) {
			if _, err := c.ServerHistory(ctx, p.ID, nil, at, at+420); err != nil {
				t.Fatal(err)
			}
		})
	}
	t.Run("SSE summary and trend count only primary subscriptions", func(t *testing.T) {
		h, err := c.ServerHistory(ctx, "sse", nil, at, at+360)
		if err != nil || len(h.Series) != 1 {
			t.Fatalf("SSE trend: %+v, %v", h, err)
		}
		for i, want := range []float64{0, 1, 2, 3, 14, -1, 16} {
			v, err := c.ServerAvailability(ctx, at+int64(i)*60)
			if err != nil {
				t.Fatal(err)
			}
			got, ok := v.Values["sse"]
			point := h.Series[0].Values[i]
			if want < 0 {
				if ok || point != nil {
					t.Fatal("missing SSE sample reported as a reading")
				}
			} else if !ok || got != want || point == nil || *point != want {
				t.Fatalf("SSE at step %d: summary=%+v, trend=%v, want %g", i, v, point, want)
			}
		}
	})
	legacy, err := c.ServerAvailability(ctx, at+180)
	if err != nil || legacy.Values["cpu"] != 20 || legacy.Values["memory"] != 20 {
		t.Fatalf("legacy availability %+v, %v", legacy, err)
	}
	for _, second := range []int64{240, 480} {
		availability, err := c.ServerAvailability(ctx, at+second)
		if err != nil || availability.Primary != "p2" {
			t.Fatalf("leader at %d: %+v, %v", second, availability, err)
		}
		for _, key := range []string{"cpu", "memory", "cpu_time", "memory_time"} {
			if _, ok := availability.Values[key]; ok {
				t.Fatalf("%s from a previous lease at %d: %+v", key, second, availability)
			}
		}
	}
	for _, panel := range []string{"cpu", "memory"} {
		h, err := c.ServerHistory(ctx, panel, nil, at, at+540)
		if err != nil || len(h.Series) != 1 || len(h.Series[0].Values) != 10 {
			t.Fatalf("%s history: %+v, %v", panel, h, err)
		}
		for _, start := range []int{4, 8} {
			values := h.Series[0].Values
			if values[start] != nil || values[start+1] == nil || *values[start+1] != 21 {
				t.Fatalf("%s at %d: expected gap then new primary sample", panel, start)
			}
		}
	}
	// Query 50s after the last scrape: a fresh check at scrape time remains valid.
	v, err := c.ServerAvailability(ctx, at+470)
	if err != nil || v.Primary != "p2" || v.PrimaryExpiresAt != float64(at+480) || v.Values["cpu"] != 21 || v.Values["memory"] != 21 || v.Values["cpu_time"] != float64(at+410) || v.Values["memory_time"] != float64(at+410) || v.Values["postgres"] != 1 || v.Values["redis_time"] != float64(at+420-46) {
		t.Fatalf("availability %+v, %v", v, err)
	}
	if _, known := v.Values["redis"]; known {
		t.Fatal("stale dependency check reported as current")
	}
	expired, err := c.ServerAvailability(ctx, at+600)
	if err != nil || expired.Primary != "" || len(expired.Values) != 0 {
		t.Fatalf("expired scrape %+v, %v", expired, err)
	}
	if _, err := c.ServerHistory(ctx, "api-peak", nil, at, at+420); err != nil {
		t.Fatal(err)
	}
	stats, err := c.ServerHTTP(ctx, at, at+420)
	if err != nil || stats["count"] != 19 || stats["errors"] != 1 || stats["samples"] != 6 || stats["covered_seconds"] != 360 || stats["qps"] != 19.0/360 {
		t.Fatalf("summary %+v, %v", stats, err)
	}
	page, err := c.ServerRoutes(ctx, at, at+420, nil, "qps", false, 1)
	if err != nil || page.Total != 3 || !page.Partial || page.Items[0].CoveredSeconds != 360 || page.Items[0].QPS == nil || *page.Items[0].QPS != 12.0/360 || page.Items[0].Route != "/b" || *page.Items[0].Errors != 0 {
		t.Fatalf("routes %+v, %v", page, err)
	}
	filtered, err := c.ServerRoutes(ctx, at, at+420, url.Values{"route": {"/a"}}, "p95", true, 1)
	if err != nil || filtered.Total != 1 || filtered.Items[0].P95 == nil {
		t.Fatalf("route filter: %+v %v", filtered, err)
	}
	for _, tc := range []struct{ start, end, count, covered int64 }{
		{119, 120, 0, 0},  // One second cannot contain a full counter delta.
		{420, 480, 0, 0},  // Same Pod but a different lease owns the second scrape.
		{420, 540, 3, 60}, // Only the first complete interval of the new lease counts.
		{61, 180, 3, 60},  // Only the 120–180 interval has its baseline in range.
	} {
		stats, err := c.ServerHTTP(ctx, at+tc.start, at+tc.end)
		if err != nil || stats["covered_seconds"] != float64(tc.covered) || stats["count"] != float64(tc.count) {
			t.Fatalf("window %d–%d: %+v, %v", tc.start, tc.end, stats, err)
		}
		_, hasCount := stats["count"]
		if _, hasQPS := stats["qps"]; hasQPS != (tc.covered > 0) || hasCount != hasQPS {
			t.Fatalf("counter availability for %d–%d: %+v", tc.start, tc.end, stats)
		}
	}
	late, err := c.ServerRoutes(ctx, at, at+420, url.Values{"route": {"/late"}}, "qps", true, 1)
	if err != nil || len(late.Items) != 1 || !late.Partial || late.Items[0].CoveredSeconds != 180 || late.Items[0].QPS == nil || *late.Items[0].QPS != 0 {
		t.Fatalf("sparse route: %+v, %v", late, err)
	}
	trend, err := c.ServerHistory(ctx, "api-peak", nil, at+120, at+180)
	if err != nil || len(trend.Series) != 1 || len(trend.Series[0].Values) != 2 || trend.Series[0].Values[0] == nil || *trend.Series[0].Values[0] != 3 || trend.PeakTime == nil || *trend.PeakTime != float64(at+120) {
		t.Fatalf("peak trend: %+v, %v", trend, err)
	}
	wait, err := c.ServerHistory(ctx, "redis-wait-ms", nil, at, at+300)
	if err != nil || len(wait.Series) != 1 || len(wait.Series[0].Values) != 6 {
		t.Fatalf("Redis wait series: %+v, %v", wait, err)
	}
	if ms := wait.Series[0].Values[5]; ms == nil || math.Abs(*ms-2000.0/101) > 1e-6 {
		t.Fatalf("weighted Redis wait: %v", ms)
	}
	afterGap, err := c.ServerHTTP(ctx, at+540, at+660)
	if err != nil || afterGap["covered_seconds"] != 0 {
		t.Fatalf("failed baseline scrape: %+v, %v", afterGap, err)
	}
	if _, ok := afterGap["error_percent"]; ok {
		t.Fatalf("reported a definitive error rate without a baseline: %+v", afterGap)
	}
	firstError, err := c.ServerHTTP(ctx, at+300, at+360)
	if err != nil || firstError["errors"] != 1 || firstError["count"] != 4 || firstError["error_percent"] != 25 {
		t.Fatalf("first 500 in summary: %+v, %v", firstError, err)
	}
	routeError, err := c.ServerRoutes(ctx, at+300, at+360, url.Values{"route": {"/a"}}, "errors", false, 1)
	if err != nil || len(routeError.Items) != 1 || routeError.Items[0].Errors == nil || *routeError.Items[0].Errors != 50 {
		t.Fatalf("first 500 for route: %+v, %v", routeError, err)
	}
	t.Run("error routes by point", func(t *testing.T) {
		h, err := c.ServerHistory(ctx, "4xx", url.Values{"request_kind": {"transfer"}}, at+780, at+900)
		if err != nil || len(h.Series) != 1 || len(h.Series[0].Values) != 3 {
			t.Fatalf("4xx history: %+v, %v", h, err)
		}
		if h.ErrorRoutes[0] != nil {
			t.Fatal("route details before the first error")
		}
		for _, point := range []int{1, 2} {
			v, detail := h.Series[0].Values[point], h.ErrorRoutes[point]
			if v == nil || *v != 50 || detail == nil || detail.Total != 6 || len(detail.Items) != 5 ||
				detail.Items[0] != (RouteError{"/upload/1", 8}) || detail.Items[4] != (RouteError{"/upload/3", 3}) {
				t.Fatalf("expected 28 errors in 56 requests across 6 routes at %d, got %v, %+v", point, v, detail)
			}
		}
		filtered, err := c.ServerHistory(ctx, "4xx", url.Values{"route": {"/upload/1"}}, at+780, at+900)
		if err != nil || filtered.ErrorRoutes[1] == nil || filtered.ErrorRoutes[1].Total != 1 || len(filtered.ErrorRoutes[1].Items) != 1 || filtered.ErrorRoutes[1].Items[0] != (RouteError{"/upload/1", 8}) {
			t.Fatalf("filtered 4xx routes: %+v, %v", filtered, err)
		}
	})
	for _, tc := range []struct {
		panel string
		index int
		want  float64
	}{
		{"5xx", 6, 100.0 / 16},
		{"postgres-errors", 6, 1.0 / 60},
		{"redis-errors", 6, 1.0 / 60},
		{"qps", 5, 12.0 / 240}, // Four valid minutes across the switch.
		{"rpc-connect", 7, 1},  // Sixty new connections in the sole observed minute.
		{"rpc-rate", 6, 1.0 / 60},
		{"rpc-messages", 6, 1.0 / 60},
		{"postgres-ops", 6, 1.0 / 60},
		{"redis-ops", 6, 1.0 / 60},
		{"postgres-p95", 6, 95},
		{"postgres-p99", 6, 99},
		{"postgres-acquire", 6, 95},
		{"redis-p95", 6, 95},
		{"redis-p99", 6, 99},
	} {
		t.Run(tc.panel+"-coverage", func(t *testing.T) {
			h, err := c.ServerHistory(ctx, tc.panel, nil, at, at+540)
			if err != nil || len(h.Series) != 1 || len(h.Series[0].Values) != 10 {
				t.Fatalf("history: %+v, %v", h, err)
			}
			points := h.Series[0].Values
			v := points[tc.index]
			if v == nil {
				t.Fatalf("point %d missing, want %g", tc.index, tc.want)
			}
			if math.Abs(*v-tc.want) > 1e-6 {
				t.Fatalf("point %d: got %g, want %g", tc.index, *v, tc.want)
			}
			if tc.panel == "5xx" {
				detail := h.ErrorRoutes[tc.index]
				if h.ErrorRoutes[tc.index-1] != nil || detail == nil || detail.Total != 1 || len(detail.Items) != 1 || detail.Items[0] != (RouteError{"/a", 1}) {
					t.Fatalf("first 500 route: %+v", detail)
				}
			}
			if strings.HasSuffix(tc.panel, "-errors") && (points[7] == nil || math.Abs(*points[7]-1.0/120) > 1e-6) {
				t.Fatal("unchanged error counter should contribute zero on its next scrape")
			}

		})
	}
	writes, err := c.ServerHistory(ctx, "write-errors", nil, at, at+600)
	if err != nil || len(writes.Series) != 2 {
		t.Fatalf("write failure series: %+v, %v", writes, err)
	}
	for _, line := range writes.Series {
		points := line.Values
		if points[10] != nil {
			t.Fatal("failed scrape must leave a gap")
		}
		if line.Name == "未记录写入失败" {
			if points[1] == nil || *points[1] != 0 || points[6] != nil {
				t.Fatal("expected zero only for observed HTTP without a write error series")
			}
		} else if points[6] == nil || math.Abs(*points[6]-1.0/60) > 1e-6 || points[7] == nil || math.Abs(*points[7]-1.0/120) > 1e-6 {
			t.Fatal("write failure rate must retain the first error and subsequent observed interval")
		}
	}
	for _, panel := range []string{"net-receive", "net-transmit"} {
		h, err := c.ServerHistory(ctx, panel, nil, at, at+960)
		if err != nil || len(h.Series) != 1 || len(h.Series[0].Values) != 17 {
			t.Fatalf("%s history: %+v, %v", panel, h, err)
		}
		points := h.Series[0].Values
		// Promotion at minute 4, reacquisition before minute 8, and a missed
		// scrape at minute 10 all break the five-minute attribution window.
		for i := 4; i < 16; i++ {
			if points[i] != nil {
				t.Fatalf("%s at minute %d: unexpected rate %g", panel, i, *points[i])
			}
		}
		if points[16] == nil || *points[16] != 1 {
			t.Fatalf("%s: expected 1 MiB/s after a complete window", panel)
		}
	}
	wire, err := c.ServerHistory(ctx, "rpc-bytes", nil, at+360, at+420)
	if err != nil || len(wire.Series) != 2 {
		t.Fatalf("first gRPC message byte rates: %+v, %v", wire, err)
	}
	for _, line := range wire.Series {
		mib := map[string]float64{"消息 · Check · receive": 1, "帧 · Check · receive": 2}[line.Name]
		if mib == 0 || len(line.Values) != 2 || line.Values[0] == nil || line.Values[1] == nil ||
			math.Abs(*line.Values[0]-mib/60) > 1e-6 || math.Abs(*line.Values[1]-mib/120) > 1e-6 {
			t.Fatalf("wrong byte rate for %s on first message or next unchanged scrape", line.Name)
		}
	}
}

func TestServiceIrregularScrapesVictoriaMetrics(t *testing.T) {
	base := os.Getenv("DATAFLUX_TEST_VM_URL")
	if base == "" {
		t.Skip("DATAFLUX_TEST_VM_URL is not set")
	}
	cluster := fmt.Sprintf("irregular-%d", time.Now().UnixNano())
	c := NewClient(base, cluster, time.Minute)
	at := time.Now().Unix()/300*300 - 600
	var input strings.Builder
	// The route maxima (20 and 20) occur on different scrapes. The first
	// peak precedes the last scrape of its bucket, and the peak recurs.
	for i, offset := range []int64{31, 50, 90, 140} {
		emit := func(metric, extra string, value int) {
			fmt.Fprintf(&input, "%s{cluster=%q,namespace=\"dataflux\",job=\"dataflux-metrics\",pod=\"p\",instance=\"p\"%s} %d %d\n", metric, cluster, extra, value, (at+offset)*1000)
		}
		emit("up", "", 1)
		emit("dataflux_server_is_leader", "", 1)
		emit("dataflux_primary_http_api_requests_in_flight", "", []int{20, 2, 20, 0}[i])
		emit("dataflux_http_requests_in_flight", `,request_kind="api",route="/a"`, []int{20, 1, 0, 0}[i])
		emit("dataflux_http_requests_in_flight", `,request_kind="api",route="/b"`, []int{0, 1, 20, 0}[i])
		if i >= 1 {
			emit("dataflux_http_requests_total", `,route="/a",status_code="200"`, 40*min(i-1, 1))
		}
	}
	// Two scrapes in one minute, with a nonzero counter already at the first.
	for i, offset := range []int64{301, 359, 390} {
		labels := fmt.Sprintf(`cluster=%q,namespace="dataflux",job="dataflux-metrics",pod="p",instance="p"`, cluster)
		ms := (at + offset) * 1000
		fmt.Fprintf(&input, "up{%s} 1 %d\ndataflux_server_is_leader{%s} 1 %d\n", labels, ms, labels, ms)
		fmt.Fprintf(&input, `dataflux_http_requests_total{%s,route="/b",status_code="200"} %d %d`+"\n", labels, 10*(i+1), ms)
		fmt.Fprintf(&input, "dataflux_grpc_connections_total{%s} %d %d\n", labels, 10*(i+1), ms)
	}
	resp, err := http.Post(base+"/api/v1/import/prometheus", "text/plain", strings.NewReader(input.String()))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 204 {
		t.Fatal(resp.Status)
	}
	ctx := context.Background()
	deadline := time.Now().Add(12 * time.Second)
	for {
		peaks, err := c.apiPeaks(ctx, at, at+120)
		if err != nil {
			t.Fatal(err)
		}
		if peaks.PeakTime != nil && *peaks.PeakTime == float64(at+31) && peaks.Peak != nil && *peaks.Peak == 20 && len(peaks.Series) > 0 && peaks.Series[0].Values[2] != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("peak data not ready: %+v", peaks)
		}
		time.Sleep(250 * time.Millisecond)
	}
	for _, panel := range []string{"qps", "rpc-connect"} {
		t.Run(panel+" same-bucket rate", func(t *testing.T) {
			var filters url.Values
			if panel == "qps" {
				filters = url.Values{"route": {"/b"}}
			}
			h, err := c.ServerHistory(ctx, panel, filters, at+300, at+420)
			if err != nil || len(h.Series) != 1 || len(h.Series[0].Values) != 3 {
				t.Fatalf("history: %+v, %v", h, err)
			}
			for i, want := range []float64{10.0 / 58, 20.0 / 89} {
				got := h.Series[0].Values[i+1]
				if got == nil {
					t.Fatalf("no rate at +%ds", 360+60*i)
				}
				if math.Abs(*got-want) > 1e-9 {
					t.Fatalf("rate at +%ds: got %g, want %g", 360+60*i, *got, want)
				}
			}
		})
	}
	// A long window includes both tied peaks in a single display bucket.
	long, err := c.ServerHistory(ctx, "api-peak", nil, at+140-30*86400, at+140)
	if err != nil || long.Points > 361 || long.Peak == nil || *long.Peak != 20 || long.PeakTime == nil || *long.PeakTime != float64(at+31) {
		t.Fatalf("30-day peak: %+v, %v", long, err)
	}
	for _, tc := range []struct {
		from, to int64
		peak     *float64
	}{{0, 30, nil}, {91, 140, new(float64)}} {
		h, err := c.ServerHistory(ctx, "api-peak", nil, at+tc.from, at+tc.to)
		if err != nil || (h.Peak == nil) != (tc.peak == nil) || h.Peak != nil && (*h.Peak != 0 || h.PeakTime == nil || *h.PeakTime != float64(at+140)) {
			t.Fatalf("missing or zero peak in %d–%d: %+v %v", tc.from, tc.to, h, err)
		}
	}
	for _, tc := range []struct{ from, to, count, seconds int64 }{
		{300, 360, 10, 58}, {300, 359, 10, 58}, {301, 359, 10, 58},
		{300, 390, 20, 89}, {320, 390, 10, 31},
	} {
		stats, err := c.ServerHTTP(ctx, at+tc.from, at+tc.to)
		want := float64(tc.count) / float64(tc.seconds)
		if err != nil || stats["count"] != float64(tc.count) || stats["covered_seconds"] != float64(tc.seconds) || stats["qps"] != want {
			t.Fatalf("same-bucket HTTP %d–%d: %+v %v", tc.from, tc.to, stats, err)
		}
		page, err := c.ServerRoutes(ctx, at+tc.from, at+tc.to, nil, "qps", false, 1)
		if err != nil || len(page.Items) != 1 || page.Items[0].QPS == nil || *page.Items[0].QPS != want || page.Items[0].CoveredSeconds != float64(tc.seconds) {
			t.Fatalf("same-bucket routes %d–%d: %+v %v", tc.from, tc.to, page, err)
		}
	}
	for _, end := range []int64{120, 90} {
		stats, err := c.ServerHTTP(ctx, at+50, at+end)
		if err != nil || stats["count"] != 40 || stats["covered_seconds"] != 40 || stats["qps"] != 1 {
			t.Fatalf("irregular HTTP ending at %d: %+v, %v", end, stats, err)
		}
		page, err := c.ServerRoutes(ctx, at+50, at+end, nil, "qps", false, 1)
		if err != nil || len(page.Items) != 1 || page.Items[0].CoveredSeconds != 40 || page.Items[0].QPS == nil || *page.Items[0].QPS != 1 {
			t.Fatalf("irregular route: %+v %v", page, err)
		}
	}
	// A second, idle 50-second interval must be weighted by its duration.
	for _, end := range []int64{140, 180} {
		weighted, err := c.ServerHTTP(ctx, at+50, at+end)
		if err != nil || weighted["covered_seconds"] != 90 || math.Abs(weighted["qps"]-40.0/90) > 1e-9 {
			t.Fatalf("weighted QPS ending at %d: %+v, %v", end, weighted, err)
		}
	}
	// The trend also covers the idle 31–50s interval: the first full
	// scrape had no counter, and the next scrape reported zero.
	trend, err := c.ServerHistory(ctx, "qps", nil, at, at+180)
	if err != nil || len(trend.Series) != 1 || trend.Series[0].Values[3] == nil || math.Abs(*trend.Series[0].Values[3]-40.0/109) > 1e-9 {
		t.Fatalf("weighted QPS trend: %+v, %v", trend, err)
	}

	for panel, want := range map[string]float64{"qps": 40.0 / 59, "api-peak": 20} {
		h, err := c.ServerHistory(ctx, panel, nil, at, at+120)
		if err != nil || len(h.Series) != 1 || len(h.Series[0].Values) != 3 {
			t.Fatalf("%s history: %+v %v", panel, h, err)
		}
		v := h.Series[0].Values
		if v[2] == nil || math.Abs(*v[2]-want) > 1e-9 || (panel == "api-peak" && (v[1] == nil || *v[1] != 20)) {
			t.Fatalf("%s did not retain irregular observations: %+v", panel, h)
		}
	}
}

func TestServiceResourceWindowsOffGridVM(t *testing.T) {
	base := os.Getenv("DATAFLUX_TEST_VM_URL")
	if base == "" {
		t.Skip("DATAFLUX_TEST_VM_URL is not set")
	}
	cluster := fmt.Sprintf("service-resource-grid-%d", time.Now().UnixNano())
	client := NewClient(base, cluster, 30*time.Second)
	at := time.Now().Unix()/60*60 - 1200
	target := fmt.Sprintf(`namespace="dataflux",cluster=%q,pod="primary"`, cluster)
	app := target + `,job="dataflux-metrics",instance="primary"`
	var input strings.Builder
	for i := 0; i < 28; i++ {
		// Independent clocks: app scrapes at :21/:51, resource rules at :00.
		tick := at + int64(30*i)
		emit := func(name, labels string, value, stamp int64) {
			fmt.Fprintf(&input, "%s{%s} %d %d\n", name, labels, value, stamp*1000)
		}
		role := int64(1)
		if i == 20 {
			role = 0 // The same legacy Pod loses and regains leadership.
		}
		emit("up", app, 1, tick+21)
		emit("dataflux_metrics_collector_enabled", app+`,collector="worker"`, role, tick+21)
		if i < 20 {
			container := target + `,container="dataflux",job="kubelet",metrics_path="/metrics/cadvisor"`
			emit("container_memory_working_set_bytes", container, 50, tick+8)
			emit("container_spec_memory_limit_bytes", container, 200, tick+8)
		}
		if i%2 == 0 {
			for _, rule := range []string{"k8s_container_rate_cpu_core_used_limit", "k8s_container_rate_mem_no_cache_limit"} {
				emit(rule, target+`,container="dataflux"`, 24, tick)
			}
		}
		for _, dir := range []string{"receive", "transmit"} {
			emit("container_network_"+dir+"_bytes_total", target+`,job="kubelet",metrics_path="/metrics/cadvisor",interface="eth0"`, int64(i)*30*1048576, tick+8)
		}
	}
	resp, err := http.Post(base+"/api/v1/import/prometheus", "text/plain", strings.NewReader(input.String()))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatal(resp.Status)
	}
	ctx := t.Context()
	deadline := time.Now().Add(10 * time.Second)
	for {
		v, err := client.ServerAvailability(ctx, at+507)
		if err != nil {
			t.Fatal(err)
		}
		if v.Primary != "" {
			if v.Values["cpu"] != 24 || v.Values["memory"] != 25 || v.Values["memory_time"] != float64(at+488) || v.Values["cpu_time"] != float64(at+480) {
				t.Fatalf("off-grid summary: %+v", v)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("test scrapes not visible")
		}
		time.Sleep(200 * time.Millisecond)
	}
	for _, panel := range []string{"cpu", "memory", "net-receive", "net-transmit"} {
		for _, end := range []int64{507, 510} {
			h, err := client.ServerHistory(ctx, panel, nil, at+end-60, at+end)
			if err != nil || len(h.Series) != 1 || len(h.Series[0].Values) != 3 {
				t.Fatalf("%s ending at +%ds: %+v, %v", panel, end, h, err)
			}
			want := 24.0
			if panel == "memory" {
				want = 25
			}
			if strings.HasPrefix(panel, "net-") {
				want = 1
			}
			for i, point := range h.Series[0].Values {
				if point == nil || *point != want {
					t.Fatalf("%s ending at +%ds, point %d: want %g, got %v", panel, end, i, want, point)
				}
			}
		}
		h, err := client.ServerHistory(ctx, panel, nil, at+627, at+657)
		if err != nil || len(h.Series) != 0 {
			t.Fatalf("%s used a pre-promotion sample: %+v, %v", panel, h, err)
		}
	}
}

func TestServerContainerCPUVM(t *testing.T) {
	base := os.Getenv("DATAFLUX_TEST_VM_URL")
	if base == "" {
		t.Skip("DATAFLUX_TEST_VM_URL is not set")
	}
	cluster := fmt.Sprintf("service-cpu-%d", time.Now().UnixNano())
	c := NewClient(base, cluster, 30*time.Second)
	at := time.Now().Unix()/60*60 - 1200
	target := fmt.Sprintf(`namespace="dataflux",cluster=%q,pod="server"`, cluster)
	app := target + `,job="dataflux-metrics",instance="server"`
	container := target + `,container="dataflux-server"`
	cadvisor := container + `,job="kubelet",metrics_path="/metrics/cadvisor"`
	var input strings.Builder
	emit := func(name, labels string, value float64, sec int64) {
		fmt.Fprintf(&input, "%s{%s} %g %d\n", name, labels, value, (at+sec)*1000)
	}
	for sec := int64(0); sec <= 360; sec += 30 {
		emit("up", app, 1, sec)
		emit("dataflux_server_is_leader", app, 1, sec)
		start := at
		if sec >= 300 {
			start = at + 275 // Same Pod reacquires the lease after the +270s scrape.
		}
		emit("dataflux_server_leader_since_timestamp_seconds", app, float64(start), sec)
	}
	// A high standby rate, two irregular scrapes at 0.5 cores, then idle.
	// The second lease starts with a large jump that must not be counted.
	for _, sample := range []struct{ sec, total int64 }{
		{-9, 10}, {7, 100}, {49, 121}, {89, 121}, {149, 121}, {180, 121}, {245, 121},
		{285, 900}, {315, 930}, {345, 960},
	} {
		sec := sample.sec
		emit("container_cpu_usage_seconds_total", cadvisor+`,cpu="total"`, float64(sample.total), sec)
		quota := 200000.0
		if sec == 345 {
			quota = -1 // Unlimited: fall back only for the Limit series.
		}
		emit("container_spec_cpu_quota", cadvisor, quota, sec)
		emit("container_spec_cpu_period", cadvisor, 100000, sec)
		if sec != 285 && sec != 315 {
			emit("kube_pod_container_resource_requests", container+`,resource="cpu",unit="core"`, 0.25, sec)
		}
	}
	for _, sec := range []int64{119, 311, 342} {
		emit("k8s_container_rate_cpu_core_used_limit", container, 11, sec)
		emit("k8s_container_rate_cpu_core_used_request", container, 22, sec)
	}
	resp, err := http.Post(base+"/api/v1/import/prometheus", "text/plain", strings.NewReader(input.String()))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatal(resp.Status)
	}
	ctx := t.Context()
	deadline := time.Now().Add(10 * time.Second)
	for {
		v, err := c.ServerAvailability(ctx, at+360)
		if err != nil {
			t.Fatal(err)
		}
		if v.Values["cpu_time"] == float64(at+342) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("CPU fallback not visible: %+v", v)
		}
		time.Sleep(200 * time.Millisecond)
	}
	h, err := c.ServerHistory(ctx, "cpu", nil, at, at+360)
	if err != nil || len(h.Series) != 2 {
		t.Fatalf("CPU history: %+v, %v", h, err)
	}
	for _, tc := range []struct {
		sec, stamp     int64
		limit, request float64
	}{
		{30, 0, 0, 0}, // Only one in-term scrape.
		{60, 49, 25, 200},
		{120, 89, 50 * 21.0 / 82, 400 * 21.0 / 82},
		{270, 245, 0, 0}, // Idle is a valid sample, including a zero rate.
		{300, 0, 0, 0},
		{330, 315, 50, 22}, // No new Request yet.
		{360, 342, 11, 400},
	} {
		v, err := c.ServerAvailability(ctx, at+tc.sec)
		if err != nil {
			t.Fatal(err)
		}
		got, present := v.Values["cpu"]
		stamp, timed := v.Values["cpu_time"]
		if present != (tc.stamp != 0) || timed != present || present && (math.Abs(got-tc.limit) > 1e-6 || stamp != float64(at+tc.stamp)) {
			t.Errorf("summary at +%ds: %+v, want %g at +%ds", tc.sec, v, tc.limit, tc.stamp)
		}
		for _, s := range h.Series {
			want := map[string]float64{"占 Limit": tc.limit, "占 Request": tc.request}[s.Name]
			point := s.Values[tc.sec/30]
			if (point != nil) != (tc.stamp != 0) || point != nil && math.Abs(*point-want) > 1e-6 {
				t.Errorf("%s at +%ds: got %v, want %g (stamp +%ds)", s.Name, tc.sec, point, want, tc.stamp)
			}
		}
	}
}
