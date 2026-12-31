package monitoring

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

var ErrChooseInterface = errors.New("网卡数据量超限，请选择一张网卡查看")
var errResponseTooLarge = errors.New("metrics response too large")

var ErrBusy = errors.New("monitoring query capacity reached")
var ErrInput = errors.New("invalid monitoring range or filter")

type upstreamBusy struct{ retryAfter string }

func (e *upstreamBusy) Error() string { return ErrBusy.Error() }
func (e *upstreamBusy) Unwrap() error { return ErrBusy }

// RetryAfter preserves the upstream HTTP date or delay. Local query slots
// have no upstream response and use the short default delay.
func RetryAfter(err error) string {
	var busy *upstreamBusy
	if errors.As(err, &busy) {
		return busy.retryAfter
	}
	return "2"
}

const maxHistorySeries = 128

type Client struct {
	processMode                     bool
	endpoint, cluster, scrapeWindow string
	step                            int64
	http                            *http.Client
	slots                           chan struct{}
}

// UseProcessMetrics selects process counters on hosts without Kubernetes or cAdvisor.
func (c *Client) UseProcessMetrics() { c.processMode = true }

func NewClient(base, cluster string, interval time.Duration) *Client {
	return &Client{
		endpoint:     strings.TrimRight(base, "/") + "/api/v1/",
		cluster:      cluster,
		step:         int64(interval / time.Second),
		scrapeWindow: strconv.Itoa(int(2*interval/time.Second)) + "s",
		slots:        make(chan struct{}, 4),
		http: &http.Client{
			Timeout:       6 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

type Series struct {
	Name      string     `json:"name"`
	Interface string     `json:"interface,omitempty"`
	Values    []*float64 `json:"values"`
}
type RouteError struct {
	Route string  `json:"route"`
	Count float64 `json:"count"`
}

type ErrorRoutes struct {
	Total int          `json:"total"`
	Items []RouteError `json:"items"`
}

type History struct {
	// Sparse tooltip metadata keyed by the same grid index as Series.Values.
	ErrorRoutes map[int]*ErrorRoutes `json:"error_routes,omitempty"`
	Peak        *float64             `json:"peak,omitempty"`
	PeakTime    *float64             `json:"peak_time,omitempty"`
	LastSample  *float64             `json:"last_sample"`
	Start       int64                `json:"start"`
	End         int64                `json:"end"` // The final interval can be shorter than Step.
	Step        int64                `json:"step"`
	Points      int                  `json:"points"`
	Series      []Series             `json:"series"`
}

func validWindow(workerID string, from, to int64) bool {
	return workerID != "" && len(workerID) <= 512 && from > 0 && to > from && to-from <= 30*86400 && to <= time.Now().Unix()
}

// The first plotted point may use a scrape from the preceding interval.
func (c *Client) historyGrid(from, to int64) (first, step, lookback int64) {
	step = max(c.step, (to-from+358)/359)
	if step == c.step {
		first = from + (to-from)%step
	} else {
		// Anchor downsampled history to the epoch so a rolling window reuses it.
		first = (from + step - 1) / step * step
	}
	return first, step, to - first + c.step
}

func (c *Client) WorkerHistory(ctx context.Context, workerID, panel, nic string, from, to int64) (*History, error) {
	if !validWindow(workerID, from, to) || len(nic) > 128 {
		return nil, ErrInput
	}
	from, step, lookback := c.historyGrid(from, to)
	var expr string
	var allInterfaces bool
	for _, p := range WorkerPanels {
		if p.ID == panel && (nic == "" || p.Network) {
			expr = c.workerQuery(p, workerID, nic)
			allInterfaces = p.Network && nic == ""
			if allInterfaces {
				// Each network panel plots one measurement, grouped by NIC and direction.
				// Include the scrape interval preceding the first evaluation on the grid.
				if err := c.checkNetworkSeries(ctx, p.metrics[0].name, workerID, lookback, to); err != nil {
					return nil, err
				}
			}
			break
		}
	}
	if expr == "" {
		return nil, ErrInput
	}
	return c.readHistory(ctx, expr, workerID, from, to, step, allInterfaces)
}

func (c *Client) readHistory(ctx context.Context, expr, defaultName string, from, to, step int64, allInterfaces bool) (*History, error) {
	return c.readHistoryWithTail(ctx, expr, expr, defaultName, from, to, step, allInterfaces)
}

func (c *Client) readHistoryWithTail(ctx context.Context, expr, tailExpr, defaultName string, from, to, step int64, allInterfaces bool) (*History, error) {
	gridEnd := from + (to-from)/step*step
	points := int((gridEnd-from)/step) + 1
	rows, err := c.rangeRows(ctx, expr, from, gridEnd, step)
	if err == nil && gridEnd < to {
		// Only the exact endpoint needs a separate evaluation.
		var tail []matrixRow
		tail, err = c.rangeRows(ctx, tailExpr, to, to, step)
		rows = append(rows, tail...)
		points++
	}
	if allInterfaces && errors.Is(err, errResponseTooLarge) {
		return nil, ErrChooseInterface
	}
	if err != nil {
		return nil, err
	}

	out := &History{Start: from, End: to, Step: step, Points: points, Series: []Series{}}
	type seriesKey struct{ measure, nic, direction string }
	indices := make(map[seriesKey]int)
	for _, row := range rows {
		meta := row.Metric["history_meta"]
		key := seriesKey{row.Metric["measure"], row.Metric["interface_id"], row.Metric["direction"]}
		index, exists := indices[key]
		if meta == "" && !exists {
			if len(out.Series) >= maxHistorySeries {
				if allInterfaces {
					return nil, ErrChooseInterface
				}
				return nil, errors.New("too many metric series")
			}
			name := row.Metric["measure"]
			nic := row.Metric["interface_id"]
			if nic != "" {
				name = nic
				switch row.Metric["direction"] {
				case "receive":
					name += " · 接收"
				case "transmit":
					name += " · 发送"
				}
			}
			if name == "" {
				name = defaultName
			}
			index = len(out.Series)
			indices[key] = index
			out.Series = append(out.Series, Series{Name: name, Interface: nic, Values: make([]*float64, points)})
		}
		for _, pair := range row.Values {
			var stamp float64
			var value string
			if len(pair) != 2 || json.Unmarshal(pair[0], &stamp) != nil || json.Unmarshal(pair[1], &value) != nil {
				return nil, errors.New("invalid metrics sample")
			}
			offset := int64(stamp) - from
			point := int(offset / step)
			if stamp == float64(to) {
				point = points - 1
			} else if stamp != float64(int64(stamp)) || offset < 0 || offset%step != 0 || int64(stamp) > gridEnd {
				return nil, errors.New("sample outside requested grid")
			}
			n, err := strconv.ParseFloat(value, 64)
			if err != nil {
				return nil, err
			}
			if !math.IsNaN(n) && !math.IsInf(n, 0) {
				switch meta {
				case "error_route", "error_route_count":
					if n <= 0 {
						continue
					}
					if out.ErrorRoutes == nil {
						out.ErrorRoutes = make(map[int]*ErrorRoutes)
					}
					detail := out.ErrorRoutes[point]
					if detail == nil {
						detail = &ErrorRoutes{}
						out.ErrorRoutes[point] = detail
					}
					if meta == "error_route_count" {
						detail.Total = int(n)
					} else {
						detail.Items = append(detail.Items, RouteError{Route: row.Metric["route"], Count: n})
					}
				case "last_sample":
					if n > 0 && n <= stamp && (out.LastSample == nil || n > *out.LastSample) {
						out.LastSample = &n
					}
				case "":
					out.Series[index].Values[point] = &n
				}
			}
		}
	}
	for _, detail := range out.ErrorRoutes {
		items := detail.Items
		sort.Slice(items, func(i, j int) bool {
			if items[i].Count == items[j].Count {
				return items[i].Route < items[j].Route
			}
			return items[i].Count > items[j].Count
		})
	}
	sort.Slice(out.Series, func(i, j int) bool { return out.Series[i].Name < out.Series[j].Name })
	return out, nil
}

type matrixRow struct {
	Metric map[string]string
	Values [][]json.RawMessage
}

func (c *Client) rangeRows(ctx context.Context, expr string, from, to, step int64) ([]matrixRow, error) {
	params := url.Values{"query": {expr}, "start": {strconv.FormatInt(from, 10)}, "end": {strconv.FormatInt(to, 10)}, "step": {strconv.FormatInt(step, 10)}}
	if from%step != 0 {
		params.Set("nocache", "1")
	}
	var payload struct {
		Status    string
		IsPartial bool
		Data      struct {
			ResultType string
			Result     []matrixRow
		}
	}
	if err := c.query(ctx, "query_range", params, &payload); err != nil {
		return nil, err
	}
	if payload.Status != "success" || payload.IsPartial || payload.Data.ResultType != "matrix" {
		return nil, errors.New("incomplete metrics response")
	}
	return payload.Data.Result, nil
}

// Count candidate identities once before requesting their full time grid.
func (c *Client) checkNetworkSeries(ctx context.Context, metric, workerID string, lookback, to int64) error {
	expr := fmt.Sprintf(`count(group by(interface_id,direction) (present_over_time(dataflux_worker_%s{%s,worker_id=%q}[%ds]))) > %d`, metric, c.scope(), workerID, lookback, maxHistorySeries)
	rows, err := c.instant(ctx, expr, to)
	if err != nil {
		return err
	}
	if len(rows) > 0 {
		return ErrChooseInterface
	}
	return nil
}

type instantRow struct {
	Metric map[string]string
	Value  []json.RawMessage
}

func (c *Client) instant(ctx context.Context, expr string, at int64) ([]instantRow, error) {
	params := url.Values{"query": {expr}, "time": {strconv.FormatInt(at, 10)}, "step": {strconv.FormatInt(c.step, 10)}}
	// VM may shift near-now evaluations backwards when serving cached results.
	if at >= time.Now().Unix()-c.step {
		params.Set("nocache", "1")
	}
	var payload struct {
		Status    string
		IsPartial bool
		Data      struct {
			ResultType string
			Result     []instantRow
		}
	}
	if err := c.query(ctx, "query", params, &payload); err != nil {
		return nil, err
	}
	if payload.Status != "success" || payload.IsPartial || payload.Data.ResultType != "vector" {
		return nil, errors.New("incomplete metrics vector")
	}
	return payload.Data.Result, nil
}

// CheckMetricsQL probes the configured tenant without reading application series.
func (c *Client) CheckMetricsQL(ctx context.Context) error {
	rows, err := c.instant(ctx, `WITH (x = vector(1)) label_set(x, "probe", "metricsql")`, time.Now().Unix())
	if err != nil {
		return err
	}
	if len(rows) != 1 || rows[0].Metric["probe"] != "metricsql" {
		return errors.New("unexpected MetricsQL probe response")
	}
	return nil
}

// Interface options depend on the worker and time window, not on a single
// chart's selection. Query one label per device rather than its full history.
type InterfaceOptions struct {
	Interfaces []string `json:"interfaces"`
	Truncated  bool     `json:"truncated"`
}

func (c *Client) WorkerInterfaces(ctx context.Context, workerID string, from, to int64) (*InterfaceOptions, error) {
	if !validWindow(workerID, from, to) {
		return nil, ErrInput
	}
	_, _, lookback := c.historyGrid(from, to)
	const limit = 512
	expr := fmt.Sprintf(`limit_offset(%d,0,sort_by_label(group by(interface_id) (count_over_time(dataflux_worker_network_interface_available{%s,worker_id=%q,interface_id!=""}[%ds])), "interface_id"))`, limit+1, c.scope(), workerID, lookback)
	rows, err := c.instant(ctx, expr, to)
	if err != nil {
		return nil, err
	}
	out := &InterfaceOptions{Interfaces: []string{}, Truncated: len(rows) > limit}
	for _, row := range rows[:min(limit, len(rows))] {
		out.Interfaces = append(out.Interfaces, row.Metric["interface_id"])
	}
	sort.Strings(out.Interfaces)
	return out, nil
}

func (c *Client) query(ctx context.Context, path string, params url.Values, dest any) error {
	params.Set("timeout", "5s")
	params.Set("deny_partial_response", "1")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint+path, strings.NewReader(params.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	case <-ctx.Done():
		return ctx.Err()
	default:
		return ErrBusy
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests {
		wait := resp.Header.Get("Retry-After")
		if _, err := strconv.ParseUint(wait, 10, 64); err == nil {
			return &upstreamBusy{wait}
		}
		if _, err := http.ParseTime(wait); err == nil {
			return &upstreamBusy{wait}
		}
		return ErrBusy
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("metrics backend returned %d", resp.StatusCode)
	}
	const maxBytes = 2 << 20
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return err
	}
	if len(body) > maxBytes {
		return errResponseTooLarge
	}
	return json.Unmarshal(body, dest)
}
