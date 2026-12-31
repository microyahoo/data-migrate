package monitoring

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

func (c *Client) ScrapeInterval() time.Duration {
	return time.Duration(c.step) * time.Second
}

// TaskSampleBounds recovers chart bounds, not execution timestamps. Aggregate
// across replicas in VM so even a long execution returns at most two values.
func (c *Client) TaskSampleBounds(ctx context.Context, task, run string, from, to int64) (int64, int64, error) {
	if !validWindow(task, from, to) || run == "" {
		return 0, 0, ErrInput
	}
	selector := fmt.Sprintf(`{%s,task_id=%q,execution_id=%q,__name__=~"dataflux_(task|shard)_(bytes_transferred|transfer_speed_bytes_per_second|transfer_speed_observable)"}[%dms]`,
		c.scope(), task, run, (to-from)*1000+1)
	expr := named("min(tfirst_over_time("+selector+"))", "first") + " or " +
		named("max(tlast_over_time("+selector+"))", "last")
	rows, err := c.instant(ctx, expr, to)
	if err != nil || len(rows) == 0 {
		return 0, 0, err
	}
	var first, last int64
	for _, row := range rows {
		n, err := row.number()
		if err != nil || n == nil || *n < float64(from) || *n > float64(to) {
			return 0, 0, fmt.Errorf("invalid task sample timestamp")
		}
		switch row.Metric["measure"] {
		case "first":
			first = int64(math.Floor(*n))
		case "last":
			last = int64(math.Ceil(*n))
		}
	}
	if first == 0 || last < first {
		return 0, 0, fmt.Errorf("incomplete task sample bounds")
	}
	// A single scrape exactly on a second still needs a drawable interval.
	if first == last {
		first = max(from, first-1)
		last = max(last, first+1)
	}
	return first, last, nil
}

// The directory is based on VM history, so retries remain selectable after
// the current shard/attempt rows have been replaced. Page before returning IDs.
type Attempt struct {
	Shard  string `json:"shard"`
	ID     string `json:"attempt"`
	Worker string `json:"worker"`
}
type AttemptPage struct {
	Items []Attempt `json:"items"`
	Total int       `json:"total"`
}

func (c *Client) TaskAttempts(ctx context.Context, task, run, shard, worker, dimension string, from, to int64, page int) (*AttemptPage, error) {
	if !validWindow(task, from, to) || run == "" || page < 1 || page > 1000000 {
		return nil, ErrInput
	}
	scope := c.scope() + fmt.Sprintf(",task_id=%q,execution_id=%q", task, run)
	if shard != "" {
		scope += ",shard_id=" + strconv.Quote(shard)
	}
	if worker != "" {
		scope += ",worker_id=" + strconv.Quote(worker)
	}
	keys, sortKeys := "shard_id,attempt_id,worker_id", `"shard_id","attempt_id","worker_id"`
	size := 6
	switch dimension {
	case "":
	case "shard_id", "worker_id":
		keys, sortKeys, size = dimension, strconv.Quote(dimension), 50
	default:
		return nil, ErrInput
	}
	expr := fmt.Sprintf(`WITH (seen=group by(%s)(present_over_time({%s,__name__=~"dataflux_shard_(bytes_transferred|transfer_speed_observable|transfer_speed_bytes_per_second)"}[%dms])))
 limit_offset(%d,%d,sort_by_label(seen,%s)) or label_set(count(seen),"measure","total")`, keys, scope, (to-from)*1000+1, size, (page-1)*size, sortKeys)
	rows, err := c.instant(ctx, expr, to)
	if err != nil {
		return nil, err
	}
	out := &AttemptPage{Items: []Attempt{}}
	for _, row := range rows {
		if row.Metric["measure"] == "total" {
			n, e := row.number()
			if e != nil {
				return nil, e
			}
			if n != nil {
				out.Total = int(*n)
			}
			continue
		}
		out.Items = append(out.Items, Attempt{row.Metric["shard_id"], row.Metric["attempt_id"], row.Metric["worker_id"]})
	}
	return out, nil
}

func (c *Client) TaskHistory(ctx context.Context, task, run, panel string, attempts []string, from, to int64) (*History, error) {
	if !validWindow(task, from, to) || run == "" {
		return nil, ErrInput
	}
	shard := panel == "shard-speed" || panel == "shard-bytes"
	speed := panel == "task-speed" || panel == "shard-speed"
	if !shard && panel != "task-speed" && panel != "task-bytes" || shard != (len(attempts) > 0) || len(attempts) > 6 {
		return nil, ErrInput
	}
	scope := c.scope() + fmt.Sprintf(",task_id=%q,execution_id=%q", task, run)
	prefix := "dataflux_task_"
	labels := "task_id,execution_id"
	unit := "1073741824"
	suffix := "bytes_transferred"
	title := "任务累计传输"
	if shard {
		ids := make([]string, len(attempts))
		for i, id := range attempts {
			if id == "" || len(id) > 512 {
				return nil, ErrInput
			}
			ids[i] = regexp.QuoteMeta(id)
		}
		scope += ",attempt_id=~" + strconv.Quote(strings.Join(ids, "|"))
		prefix = "dataflux_shard_"
		labels += ",shard_id,attempt_id,worker_id"
	}
	if speed {
		unit = "1048576"
		suffix = "transfer_speed_bytes_per_second"
		title = "任务传输速度"
	}
	span := to - from
	// Rounding the start down and the extended end up can add one second
	// to the two-period bound for a sub-period execution.
	shortWindow := span <= 2*c.step+1
	raw := prefix + suffix + "{" + scope + "}"
	metric := "value(" + raw + ")"
	if speed {
		// Speed and its flag share all labels. Match them before reducing
		// to chart dimensions, even when a display name changes mid-run.
		flag := prefix + "transfer_speed_observable{" + scope + "}"
		metric = fmt.Sprintf(`value(%[1]s)
 and (last_over_time(%[2]s[%[3]ds]) == 1)
 and (stamp(%[1]s) == stamp(%[2]s))`, raw, flag, c.step)
	}
	if shortWindow {
		// Sparse samples can span a label change. Rank only valid series
		// by their raw scrape timestamps, then read the winning series.
		metric = fmt.Sprintf(`last_over_time(%[1]s[%[2]ds]) and
 topk by(%[3]s)(1, stamp(%[1]s) and (%[4]s))`, raw, c.step, labels, metric)
	}
	metric = "max by(" + labels + ")(" + metric + ")/" + unit
	if shard {
		metric = fmt.Sprintf(`label_join((%s),"measure"," · ","shard_id","attempt_id","worker_id")`, metric)
	}
	var step int64
	switch {
	case span <= 3600:
		step = 60
	case span <= 6*3600:
		step = 120
	case span <= 86400:
		step = 300
	case span <= 7*86400:
		step = 900
	default:
		step = 7200
	}
	step = max(c.step, step)
	// Keep the speed and its validity bit on the same scrape. VM can retain
	// different timestamps for sparse task series and continuous health series.
	// On short windows also accept a sample covered by a fresh snapshot on the
	// same primary. If the latest snapshot postdates the sample, require a
	// healthy preceding snapshot as well, never just a future confirmation.
	const template = `WITH (stamp(m)=tlast_over_time(m[%[2]ds]), upstamp=stamp(up{%[1]s}),
 sampled(m)=last_over_time(m[%[2]ds]) and (tlast_over_time(m[%[2]ds]) == on(instance,pod) group_left() upstamp),
 candidates=upstamp and (last_over_time(up{%[1]s}[%[2]ds])==1)
 and on(instance,pod) (sampled(dataflux_metrics_collector_enabled{%[1]s,collector="business"})==1),
 newest=candidates == on() group_left() max(candidates),
 chosen=newest and on() (count(newest)==1),
 snapshot=sampled(dataflux_metrics_snapshot_last_success_timestamp_seconds{%[1]s,collector="business"}),
 age=upstamp - on(instance,pod) group_left() snapshot,
 valid=chosen and (age>=0) and (age<=30) and on(instance,pod) (sampled(dataflux_business_observation_valid{%[1]s})==1),
 %[6]s
 value(m)=accepted(m) and (stamp(m) %[3]s) and on(instance,pod) valid, reading=%[4]s) %[5]s`
	accept := "accepted(m)=sampled(m),"
	if shortWindow {
		// A failed collection can re-export stale values. Do not infer
		// freshness across an explicitly invalid snapshot. A reading paired
		// with the latest valid scrape needs no such inference.
		accept = fmt.Sprintf(`fresh=snapshot and on(instance,pod) valid,
 clean=min_over_time(dataflux_business_observation_valid{%s}[%ds]) == 1,
 lag(m,s)=stamp(m) - on(instance,pod) group_left() s,
 covered(m,s)=(lag(m,s)>=0) and (lag(m,s)<=30),
 inferred(m)=last_over_time(m[%ds]) and (covered(m,fresh) or
   ((stamp(m) < on(instance,pod) group_left() upstamp) and covered(m,fresh offset %ds))),
 accepted(m)=sampled(m) or (inferred(m) and on(instance,pod) clean),`, c.scope(), c.step, c.step, c.step)
	}
	query := func(lowerBound, rollup string) string {
		return fmt.Sprintf(template, c.scope(), c.step, lowerBound, metric, rollup, accept)
	}
	lowerBound := fmt.Sprintf(">= %d", from)
	// Use scrape-aligned bucket boundaries. The first and last buckets only
	// include scrapes within the requested window.
	first := (from + c.step - 1) / c.step * c.step
	if step == c.step || first >= to {
		gridEnd := to - (to-from)%step
		tail := query(fmt.Sprintf("> %d", gridEnd), "reading")
		return c.readHistoryWithTail(ctx, query(lowerBound, "reading"), tail, title, from, to, step, false)
	}
	bucket := func(width int64) string {
		return fmt.Sprintf("last_over_time(reading[%ds:%ds])", width, c.step)
	}
	expr := query(lowerBound, bucket(step))
	gridEnd := first + (to-first)/step*step
	tail := expr
	if gridEnd < to {
		// The endpoint can fall between two inner evaluations. Also evaluate
		// at to to capture the final scrape, excluding the preceding bucket.
		tail = query(fmt.Sprintf("> %d", gridEnd), "reading or "+bucket(to-gridEnd))
	}
	return c.readHistoryWithTail(ctx, expr, tail, title, first, to, step, false)
}
