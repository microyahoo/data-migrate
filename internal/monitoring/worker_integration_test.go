package monitoring

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// Run against a disposable single-node VictoriaMetrics. No deployment credentials
// are used; the test imports uniquely scoped samples and exercises query_range.
func TestWorkerHistoryVictoriaMetrics(t *testing.T) {
	base := os.Getenv("DATAFLUX_TEST_VM_URL")
	if base == "" {
		t.Skip("DATAFLUX_TEST_VM_URL is not set")
	}
	now := time.Now()
	cluster := fmt.Sprintf("worker-test-%d", now.UnixNano())
	start := now.Truncate(time.Minute).Add(-10 * time.Minute).Unix()
	client := NewClient(base, cluster, time.Minute)
	if err := client.CheckMetricsQL(context.Background()); err != nil {
		t.Fatal(err)
	}
	worker := "worker-01"
	var input strings.Builder
	for i := 0; i < 4; i++ {
		stamp := start + int64(i)*60
		emit := func(name, labels string, value float64) {
			fmt.Fprintf(&input, "%s{cluster=%q,namespace=%q,job=%q,instance=%q%s} %g %d\n", name, cluster, "dataflux", "dataflux-metrics", "leader", labels, value, stamp*1000)
		}
		emit("up", "", 1)
		for _, collector := range []string{"worker", "business"} {
			labels := fmt.Sprintf(`,collector=%q`, collector)
			emit("dataflux_metrics_collector_enabled", labels, 1)
			emit("dataflux_metrics_snapshot_last_success_timestamp_seconds", labels, float64(stamp-4))
		}
		emit("dataflux_business_observation_valid", "", 1)
		w := `,worker_id="worker-01",region="east"`
		emit("dataflux_worker_connected", w, 1)
		emit("dataflux_worker_resource_sample_state", w+`,state="fresh"`, 1)
		for _, domain := range []string{"cpu", "memory"} {
			if i == 2 {
				continue
			}
			emit("dataflux_worker_resource_domain_state", w+`,state="available",domain="`+domain+`"`, 1)
		}
		emit("dataflux_worker_transfer_speed_observable", w, 1)
		if i == 3 {
			for n := 0; n < 65; n++ {
				nic := w + fmt.Sprintf(`,interface_id="virtual-%02d"`, n)
				emit("dataflux_worker_network_interface_available", nic, 1)
				for _, dir := range []string{"receive", "transmit"} {
					labels := nic + fmt.Sprintf(",direction=%q", dir)
					emit("dataflux_worker_network_interface_bytes_per_second", labels, 1)
					if n < 63 || (n == 63 && dir == "receive") {
						emit("dataflux_worker_network_interface_packets_per_second", labels, 1)
					}
				}
			}
		}
		emit("dataflux_worker_network_interface_available", w+`,interface_id="eth0"`, 1)
		for _, panel := range WorkerPanels {
			for _, metric := range panel.metrics {
				if panel.ID == "load" && metric.name == "cpu_capacity_cores" {
					continue // Already emitted by cpu-capacity.
				}
				labels := w
				if panel.Network {
					labels += `,interface_id="eth0"`
					if panel.ID != "network-utilization" {
						labels += `,direction="receive"`
					}
				}
				if i == 2 && (panel.ID == "cpu" || metric.name == "cpu_capacity_cores") {
					continue
				}
				if i == 2 && (metric.name == "service_memory_cache_bytes" || metric.name == "rclone_resident_memory_bytes") {
					continue
				}
				value := float64(i) / 4
				if panel.Unit == "GiB" {
					value *= 1 << 30
				}
				emit("dataflux_worker_"+metric.name, labels, value)
			}
		}
	}
	// After the original samples, overlap two leaders. Give the same two
	// targets another simultaneous scrape, then omit worker data on the new one.
	leaderScrape := func(instance string, offset int64, shards *int) {
		stamp := start + offset
		emit := func(name, labels string, value int64) {
			fmt.Fprintf(&input, "%s{cluster=%q,namespace=%q,job=%q,instance=%q%s} %d %d\n", name, cluster, "dataflux", "dataflux-metrics", instance, labels, value, stamp*1000)
		}
		emit("up", "", 1)
		emit("dataflux_metrics_collector_enabled", `,collector="business"`, 1)
		emit("dataflux_metrics_snapshot_last_success_timestamp_seconds", `,collector="business"`, stamp-4)
		emit("dataflux_business_observation_valid", "", 1)
		if shards != nil {
			emit("dataflux_worker_transferring_shards", `,worker_id="worker-01",region="east"`, int64(*shards))
		}
	}
	oldValue, newValue := 12, 2
	// Put a brief observation on an older weekly grid point.
	const week = 7 * 86400
	const weekStep = (week + 358) / 359
	spike := (start - 2*86400) / weekStep * weekStep
	leaderScrape("leader", spike-start, &oldValue)
	leaderScrape("leader", 310, &oldValue)
	leaderScrape("new-leader", 320, &newValue)
	leaderScrape("leader", 370, &oldValue)
	leaderScrape("new-leader", 370, &newValue)
	leaderScrape("new-leader", 380, nil)
	leaderScrape("new-leader", 385, &oldValue)
	resp, err := http.Post(base+"/api/v1/import/prometheus", "text/plain", strings.NewReader(input.String()))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 204 {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("import %d: %s", resp.StatusCode, b)
	}
	// The import endpoint acknowledges before the data becomes searchable.
	deadline := time.Now().Add(10 * time.Second)
	for {
		h, err := client.WorkerHistory(context.Background(), worker, "cpu", "", start+30, start+210)
		if err != nil {
			t.Fatal(err)
		}
		if len(h.Series) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("imported CPU series unavailable")
		}
		time.Sleep(250 * time.Millisecond)
	}
	for _, p := range WorkerPanels {
		t.Run(p.ID, func(t *testing.T) {
			nic := ""
			if p.Network {
				nic = "eth0"
			}
			h, err := client.WorkerHistory(context.Background(), worker, p.ID, nic, start+30, start+270)
			if err != nil {
				t.Fatal(err)
			}
			if h.LastSample == nil || *h.LastSample != float64(start+180) {
				t.Fatalf("wrong last valid scrape: %v", h.LastSample)
			}
			if len(h.Series) != len(p.metrics) {
				t.Fatalf("got %d series, want %d", len(h.Series), len(p.metrics))
			}
			for _, s := range h.Series {
				if len(s.Values) != 5 || s.Values[4] != nil || s.Values[0] == nil || *s.Values[0] != 0 || s.Values[3] == nil {
					t.Fatalf("missing observed samples: %+v", s)
				}
				if p.GroupID == "mem" {
					want := .75
					if p.Unit == "%" {
						want = 75
					}
					missing := p.ID == "memory-capacity" || (p.ID == "memory" && s.Name != "服务总用量 / 上限") ||
						s.Name == "服务缓存" || s.Name == "rclone 进程 RSS"
					if *s.Values[3] != want || (s.Values[2] == nil) != missing {
						t.Fatalf("incorrect memory units or availability for %s: %+v", s.Name, s.Values)
					}
				}
				if p.ID == "cpu-capacity" && (s.Name == "容量") != (s.Values[2] == nil) {
					t.Fatalf("CPU measurement was coupled to capacity: %+v", s)
				}
				if p.ID == "load" && (s.Name == "CPU 可用核数（核）") != (s.Values[2] == nil) {
					t.Fatalf("missing CPU capacity must leave the load sample visible: %+v", s)
				}
				if p.ID == "cpu" && (s.Values[2] != nil || *s.Values[3] != 75) {
					t.Fatal("CPU samples must distinguish zero, missing and percent")
				}
			}
		})
	}
	ctx := context.Background()
	// Stop after the last imported scrape. A single-point custom range must
	// retain its second-level phase on either side of each environment's TTL.
	for _, interval := range []time.Duration{30 * time.Second, time.Minute} {
		c := NewClient(base, cluster, interval)
		expiry := start + 180 + int64(interval/time.Second)
		for _, at := range []int64{expiry - 1, expiry} {
			point, err := c.WorkerHistory(ctx, worker, "cpu", "", at-1, at)
			if err != nil {
				t.Fatal(err)
			}
			if point.Points != 1 || point.Start != at || (point.LastSample != nil) != (at < expiry) || (len(point.Series) > 0) != (at < expiry) {
				t.Fatalf("interval %s time %d expiry %d: %+v", interval, at, expiry, point)
			}
		}
	}
	interfaces, err := client.WorkerInterfaces(ctx, worker, start, start+540)
	if err != nil || len(interfaces.Interfaces) != 66 || interfaces.Truncated {
		t.Fatalf("interface inventory %v, error %v", interfaces, err)
	}
	withinLimit, err := client.WorkerHistory(ctx, worker, "network-packets", "", start, start+180)
	if err != nil || len(withinLimit.Series) != maxHistorySeries {
		t.Fatalf("expected exactly %d series: %v", maxHistorySeries, err)
	}
	if _, err := client.WorkerHistory(ctx, worker, "network-bytes", "", start, start+180); !errors.Is(err, ErrChooseInterface) {
		t.Fatalf("expected interface selection for more than 128 lines, got %v", err)
	}
	// Last scrape at +180, first evaluation at +190. No interface samples
	// fall inside the requested window, but all 66 devices contribute at its start.
	first, end := start+190, start+250
	directory, err := client.WorkerInterfaces(ctx, worker, first, end)
	if err != nil || len(directory.Interfaces) != 66 {
		t.Fatalf("first-point interface directory %v, err %v", directory, err)
	}
	if _, err := client.WorkerHistory(ctx, worker, "network-bytes", "", first, end); !errors.Is(err, ErrChooseInterface) {
		t.Fatalf("expected first-point overflow, got %v", err)
	}
	one, err := client.WorkerHistory(ctx, worker, "network-bytes", "virtual-64", first, end)
	if err != nil || len(one.Series) != 2 {
		t.Fatalf("selected first-point interface: %+v, %v", one, err)
	}
	for _, line := range one.Series {
		if line.Values[0] == nil || line.Values[1] != nil {
			t.Fatalf("expected first point and trailing gap: %+v", line)
		}
	}
	for _, window := range []int64{6 * 3600, 7 * 86400} {
		end := start + 325
		h, err := client.WorkerHistory(ctx, worker, "shards", "", end-window, end)
		if err != nil {
			t.Fatal(err)
		}
		if h.Points < 350 || h.Points > 360 || h.Start < end-window || h.End != end || h.Start%h.Step != 0 || len(h.Series) != 1 {
			t.Fatalf("invalid grid for %ds: %+v", window, h)
		}
		last := h.Series[0].Values[h.Points-1]
		if last == nil || *last != 2 || h.LastSample == nil || *h.LastSample != float64(start+320) {
			t.Fatalf("latest sample and value did not come from new leader: %+v", h)
		}
	}
	// Refresh the same seven-day chart a minute later. Its old spike stays
	// at the same timestamp, while each response reports its own live endpoint.
	for i, end := range []int64{start + 325, start + 385} {
		h, err := client.WorkerHistory(ctx, worker, "shards", "", end-week, end)
		if err != nil {
			t.Fatal(err)
		}
		if h.Step != weekStep || (spike-h.Start)%h.Step != 0 || h.End != end || len(h.Series) != 1 {
			t.Fatalf("unexpected weekly grid: %+v", h)
		}
		values := h.Series[0].Values
		atSpike, atEnd := values[(spike-h.Start)/h.Step], values[len(values)-1]
		wantEnd := []int{newValue, oldValue}[i]
		if atSpike == nil || *atSpike != float64(oldValue) || atEnd == nil || *atEnd != float64(wantEnd) {
			t.Fatalf("refresh %d: spike %v, endpoint %v, want %d and %d", i, atSpike, atEnd, oldValue, wantEnd)
		}
	}
	for _, at := range []int64{start + 370, start + 380} {
		h, err := client.WorkerHistory(ctx, worker, "shards", "", at-1, at)
		if err != nil {
			t.Fatal(err)
		}
		if h.LastSample != nil || len(h.Series) != 0 {
			t.Fatalf("ambiguous leader or missing measurement should leave a gap: %+v", h)
		}
	}
}
