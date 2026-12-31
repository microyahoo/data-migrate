package monitoring

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func TestTaskTransferHistoryVM(t *testing.T) {
	base := os.Getenv("DATAFLUX_TEST_VM_URL")
	if base == "" {
		t.Skip("DATAFLUX_TEST_VM_URL is not set")
	}
	cluster := fmt.Sprintf("task-%d", time.Now().UnixNano())
	c := NewClient(base, cluster, time.Minute)
	at := time.Now().Unix()/60*60 - 600
	var raw strings.Builder
	for i := 0; i < 4; i++ {
		emit := func(name, extra string, v int) {
			fmt.Fprintf(&raw, "%s{namespace=\"dataflux\",job=\"dataflux-metrics\",cluster=%q,instance=\"node\",pod=\"test\"%s} %d %d\n", name, cluster, extra, v, (at+int64(i)*60)*1000)
		}
		emit("up", "", 1)
		emit("dataflux_metrics_collector_enabled", `,collector="business"`, 1)
		emit("dataflux_metrics_snapshot_last_success_timestamp_seconds", `,collector="business"`, int(at)+60*i)
		emit("dataflux_business_observation_valid", "", 1)
		scope := `,task_id="t",execution_id="r"`
		emit("dataflux_task_bytes_transferred", scope, i*1073741824)
		emit("dataflux_task_transfer_speed_bytes_per_second", scope, i*1048576)
		observable := 1
		if i == 2 {
			observable = 0
		}
		emit("dataflux_task_transfer_speed_observable", scope, observable)
		attempt := `,shard_id="s",attempt_id="a",worker_id="w1"`
		if i >= 2 {
			attempt = `,shard_id="s",attempt_id="b",worker_id="w2"`
		}
		emit("dataflux_shard_bytes_transferred", scope+attempt, (i%2)*1073741824)
		emit("dataflux_shard_transfer_speed_bytes_per_second", scope+attempt, i*1048576)
		emit("dataflux_shard_transfer_speed_observable", scope+attempt, observable)
		emit("dataflux_task_bytes_transferred", `,task_id="t",execution_id="old"`, 999)
	}
	for i := 0; i < 8; i++ {
		fmt.Fprintf(&raw, "dataflux_shard_bytes_transferred{namespace=%q,job=%q,cluster=%q,instance=%q,pod=%q,task_id=%q,execution_id=%q,shard_id=%q,attempt_id=%q,worker_id=%q} 0 %d\n",
			"dataflux", "dataflux-metrics", cluster, "node", "test", "many", "run", fmt.Sprint(i), fmt.Sprint(i), "worker", at*1000)
	}
	// A sparse execution sample can be retained between two continuous
	// health scrapes. Leave another execution with only a stale snapshot.
	for _, delta := range []int64{26, 48} {
		for _, metric := range []string{"task_transfer_speed_bytes_per_second", "task_transfer_speed_observable"} {
			fmt.Fprintf(&raw, "dataflux_%s{namespace=%q,job=%q,cluster=%q,instance=%q,pod=%q,task_id=%q,execution_id=%q} 1 %d\n",
				metric, "dataflux", "dataflux-metrics", cluster, "node", "test", "short", fmt.Sprint(delta), (at+delta)*1000)
		}
	}
	// The same attempt is scraped twice within a minute, across a name
	// backfill. Both the speed and the corrected byte count decrease.
	for _, kind := range []string{"task", "shard"} {
		for _, run := range []string{"both", "old-only", "new-only"} {
			labels := fmt.Sprintf(`task_id="renamed",execution_id=%q`, run)
			if kind == "shard" {
				labels += `,shard_id="s",attempt_id="a",worker_id="w"`
			}
			for i, delta := range []int64{1, 60} {
				if i == 1 {
					labels += `,owner_display_name="updated"`
				}
				observable := 1
				if (run == "old-only" && i == 1) || (run == "new-only" && i == 0) {
					observable = 0
				}
				emit := func(metric string, value int) {
					fmt.Fprintf(&raw, "dataflux_%s_%s{namespace=\"dataflux\",job=\"dataflux-metrics\",cluster=%q,instance=\"node\",pod=\"test\",%s} %d %d\n",
						kind, metric, cluster, labels, value, (at+delta)*1000)
				}
				emit("transfer_speed_bytes_per_second", (2-i)*1048576)
				emit("transfer_speed_observable", observable)
				emit("bytes_transferred", (2-i)*1073741824)
			}
		}
	}
	// A failed refresh retains the previous task values until the next
	// successful snapshot. Only the invalid scrape contains this task in
	// the (240,300] lookback window.
	for _, delta := range []int64{240, 260, 300} {
		emit := func(name, extra string, value int64) {
			fmt.Fprintf(&raw, "%s{namespace=\"dataflux\",job=\"dataflux-metrics\",cluster=%q,instance=\"node\",pod=\"test\"%s} %d %d\n",
				name, cluster, extra, value, (at+delta)*1000)
		}
		success, valid := at+delta, int64(1)
		if delta == 260 {
			success, valid = at+240, 0
		}
		emit("up", "", 1)
		emit("dataflux_metrics_collector_enabled", `,collector="business"`, 1)
		emit("dataflux_metrics_snapshot_last_success_timestamp_seconds", `,collector="business"`, success)
		emit("dataflux_business_observation_valid", "", valid)
		if delta < 300 {
			emit("dataflux_task_bytes_transferred", `,task_id="retained",execution_id="run"`, 1073741824)
		} else {
			emit("dataflux_task_bytes_transferred", `,task_id="fresh",execution_id="run"`, 2147483648)
		}
	}
	resp, e := http.Post(base+"/api/v1/import/prometheus", "text/plain", strings.NewReader(raw.String()))
	if e != nil {
		t.Fatal(e)
	}
	resp.Body.Close()
	if resp.StatusCode != 204 {
		t.Fatal(resp.Status)
	}
	ctx := context.Background()
	var list *AttemptPage
	deadline := time.Now().Add(12 * time.Second)
	for {
		list, e = c.TaskAttempts(ctx, "t", "r", "", "", "", at, at+180, 1)
		if e != nil {
			t.Fatal(e)
		}
		if list.Total == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(list)
		}
		time.Sleep(250 * time.Millisecond)
	}
	if len(list.Items) != 2 || list.Items[0].ID != "a" || list.Items[1].ID != "b" {
		t.Fatal(list)
	}
	t.Run("invalid snapshot", func(t *testing.T) {
		h, err := c.TaskHistory(ctx, "retained", "run", "task-bytes", nil, at+240, at+300)
		if err != nil || len(h.Series) != 1 || h.Series[0].Values[0] == nil || *h.Series[0].Values[0] != 1 || h.Series[0].Values[1] != nil {
			t.Fatalf("expected only the original sample: %+v %v", h, err)
		}
		h, err = c.TaskHistory(ctx, "fresh", "run", "task-bytes", nil, at+240, at+300)
		if err != nil || len(h.Series) != 1 || h.Series[0].Values[1] == nil || *h.Series[0].Values[1] != 2 {
			t.Fatalf("lost the recovered scrape: %+v %v", h, err)
		}
	})
	t.Run("display name backfill", func(t *testing.T) {
		for _, panel := range []string{"task-speed", "shard-speed", "task-bytes", "shard-bytes"} {
			var ids []string
			if strings.HasPrefix(panel, "shard-") {
				ids = []string{"a"}
			}
			for _, run := range []string{"both", "old-only", "new-only"} {
				want := 1.0
				if run == "old-only" && strings.HasSuffix(panel, "-speed") {
					want = 2
				}
				h, err := c.TaskHistory(ctx, "renamed", run, panel, ids, at, at+60)
				if err != nil || len(h.Series) != 1 || h.Series[0].Values[1] == nil {
					t.Errorf("%s %s: missing latest valid sample: %+v, %v", panel, run, h, err)
				} else if got := *h.Series[0].Values[1]; got != want {
					t.Errorf("%s %s: got %v, want %v", panel, run, got, want)
				}
			}
		}
	})
	t.Run("sparse execution", func(t *testing.T) {
		first, last, err := c.TaskSampleBounds(ctx, "short", "26", at, at+80)
		if err != nil || first != at+25 || last != at+26 {
			t.Fatal(first, last, err)
		}
		for _, end := range []int64{at + 28, at + 63, at + 20 + 2*c.step + 1} {
			h, err := c.TaskHistory(ctx, "short", "26", "task-speed", nil, at+20, end)
			if err != nil || len(h.Series) != 1 || h.Series[0].Values[1] == nil {
				t.Fatalf("end %d: %+v %v", end, h, err)
			}
		}
		h, err := c.TaskHistory(ctx, "short", "48", "task-speed", nil, at+40, at+63)
		if err != nil || len(h.Series) != 0 {
			t.Fatalf("stale snapshot: %+v %v", h, err)
		}
	})
	t.Run("partial tail only includes new scrapes", func(t *testing.T) {
		// The scrape at +60 is already plotted at +65. No scrape follows it by +80.
		h, err := c.TaskHistory(ctx, "t", "r", "task-speed", nil, at+5, at+80)
		if err != nil || len(h.Series) != 1 || h.Points != 3 {
			t.Fatal(h, err)
		}
		values := h.Series[0].Values
		if values[1] == nil || *values[1] != 1 || values[2] != nil {
			t.Fatal("expected a measured speed followed by a gap", values)
		}
		// Here the first scrape (zero) falls inside the final 15 seconds.
		h, err = c.TaskHistory(ctx, "t", "r", "task-speed", nil, at-70, at+5)
		if err != nil || len(h.Series) != 1 || h.Points != 3 {
			t.Fatal(h, err)
		}
		values = h.Series[0].Values
		if values[1] != nil || values[2] == nil || *values[2] != 0 {
			t.Fatal("expected a gap followed by a measured zero", values)
		}
	})
	second, e := c.TaskAttempts(ctx, "many", "run", "", "", "", at, at+180, 2)
	if e != nil || second.Total != 8 || len(second.Items) != 2 || second.Items[0].ID != "6" || second.Items[1].ID != "7" {
		t.Fatal(second, e)
	}
	long, e := c.TaskHistory(ctx, "t", "r", "task-bytes", nil, at+180-6*3600, at+180)
	if e != nil || long.Step != 120 || long.Points != 181 {
		t.Fatal(long, e)
	}
	// Both attempts fall between two 2h display points. A partial final
	// bucket with no new scrape must not repeat the preceding bucket.
	from := at - 8*86400 + 300
	for _, panel := range []string{"shard-speed", "shard-bytes"} {
		h, err := c.TaskHistory(ctx, "t", "r", panel, []string{"a", "b"}, from, at+500)
		if err != nil || h.Step != 7200 || len(h.Series) != 2 {
			t.Fatal(panel, h, err)
		}
		for i, series := range h.Series {
			want := 1.
			if panel == "shard-speed" && i == 1 {
				want = 3
			}
			for j, v := range series.Values {
				if j == h.Points-2 {
					if v == nil || *v != want {
						t.Fatalf("%s %s bucket = %v, want %v", panel, series.Name, v, want)
					}
				} else if v != nil {
					t.Fatalf("%s %s unexpected sample at %d", panel, series.Name, j)
				}
			}
		}
	}
	// The test combines the longest window with the shortest scrape interval.
	shortInterval := NewClient(base, cluster, 30*time.Second)
	h, err := shortInterval.TaskHistory(ctx, "t", "r", "shard-speed", []string{"a"}, at+300-30*86400, at+300)
	if err != nil || h.Points != 361 || len(h.Series) != 1 || h.Series[0].Values[360] == nil || *h.Series[0].Values[360] != 1 {
		t.Fatalf("30d 30s last bucket: %+v, %v", h, err)
	}
	// Only b's zero-byte and unobservable speed sample falls in this tail.
	for _, panel := range []string{"shard-speed", "shard-bytes"} {
		h, err := c.TaskHistory(ctx, "t", "r", panel, []string{"b"}, at-8*86400+60, at+145)
		if err != nil {
			t.Fatal(err)
		}
		if panel == "shard-bytes" {
			if len(h.Series) != 1 || h.Series[0].Values[h.Points-1] == nil || *h.Series[0].Values[h.Points-1] != 0 {
				t.Fatalf("%s missing valid zero: %+v", panel, h)
			}
		} else if len(h.Series) != 0 {
			t.Fatalf("unobservable speed: %+v", h)
		}
	}
	for _, dim := range []string{"", "shard_id", "worker_id"} {
		p, e := c.TaskAttempts(ctx, "t", "r", "s", "w2", dim, at, at+180, 1)
		if e != nil || p.Total != 1 || len(p.Items) != 1 {
			t.Fatalf("%s: %+v %v", dim, p, e)
		}
	}
	for _, panel := range []string{"task-speed", "task-bytes", "shard-speed", "shard-bytes"} {
		var ids []string
		if strings.HasPrefix(panel, "shard") {
			ids = []string{"a", "b"}
		}
		h, e := c.TaskHistory(ctx, "t", "r", panel, ids, at, at+180)
		if e != nil || len(h.Series) != max(1, len(ids)) {
			t.Fatalf("%s: %+v %v", panel, h, e)
		}
		v := h.Series[0].Values
		if v[0] == nil || *v[0] != 0 || v[1] == nil || *v[1] != 1 {
			t.Fatalf("%s lost zero or unit", panel)
		}
		if len(ids) > 0 {
			if v[2] != nil || h.Series[1].Values[1] != nil {
				t.Fatal("merged attempts")
			}
			v = h.Series[1].Values
		}
		if strings.HasSuffix(panel, "speed") && v[2] != nil {
			t.Fatal("unobservable speed")
		}
		if panel == "shard-bytes" && (v[2] == nil || *v[2] != 0) {
			t.Fatal("retry baseline")
		}
	}
}
