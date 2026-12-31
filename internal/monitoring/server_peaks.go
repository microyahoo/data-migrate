package monitoring

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
)

// Each plotted bucket is (left, right], except the first includes from.
// VictoriaMetrics reduces the primary's aggregate gauge before returning it.
func (c *Client) apiPeaks(ctx context.Context, from, to int64) (*History, error) {
	first, step, _ := c.historyGrid(from, to)
	metric := "dataflux_primary_http_api_requests_in_flight{" + c.scope() + "}"
	expr := fmt.Sprintf(`WITH (m=%s)
		(max(max_over_time(m[%dms])) and (time() == %d))
		or (max(max_over_time(m[%ds])) and (time() > %d) and (time() <= %d))`,
		metric, (first-from)*1000+1, first, step, first, to-(to-first)%step)
	if tail := (to - first) % step; tail != 0 {
		expr += fmt.Sprintf(" or (max(max_over_time(m[%ds])) and (time() == %d))", tail, to)
	}
	h, err := c.readHistory(ctx, expr, "API 并发", first, to, step, false)
	if err != nil || len(h.Series) == 0 {
		return h, err
	}
	index := 0
	for i, value := range h.Series[0].Values {
		if value != nil && (h.Peak == nil || *value > *h.Peak) {
			index, h.Peak = i, value
		}
	}
	if h.Peak == nil {
		return h, nil
	}

	// tmax_over_time returns the last tie. Only the first winning bucket
	// needs its original scrape timestamps to find the earliest occurrence.
	end := min(to, first+int64(index)*step)
	startMS := from * 1000
	if index > 0 {
		startMS = (first+int64(index-1)*step)*1000 + 1
	}
	params := url.Values{"query": {fmt.Sprintf("%s[%dms]", metric, end*1000-startMS+1)}, "time": {strconv.FormatInt(end, 10)}}
	var result struct {
		Status    string
		IsPartial bool
		Data      struct {
			ResultType string
			Result     []matrixRow
		}
	}
	if err := c.query(ctx, "query", params, &result); err != nil {
		return nil, err
	}
	if result.Status != "success" || result.IsPartial || result.Data.ResultType != "matrix" {
		return nil, errors.New("incomplete peak observations")
	}
	for _, series := range result.Data.Result {
		for _, pair := range series.Values {
			var ts float64
			var raw string
			if len(pair) != 2 || json.Unmarshal(pair[0], &ts) != nil || json.Unmarshal(pair[1], &raw) != nil {
				return nil, errors.New("invalid peak observation")
			}
			value, err := strconv.ParseFloat(raw, 64)
			if err != nil {
				return nil, err
			}
			if value == *h.Peak && (h.PeakTime == nil || ts < *h.PeakTime) {
				h.PeakTime = &ts
			}
		}
	}
	return h, nil
}
