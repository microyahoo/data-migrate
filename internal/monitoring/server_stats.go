package monitoring

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

// MetricsQL encodes values as strings; absence and non-finite values stay
// absent, including quantiles over an empty histogram.
func (row instantRow) number() (*float64, error) {
	var value string
	if len(row.Value) != 2 || json.Unmarshal(row.Value[1], &value) != nil {
		return nil, errors.New("invalid metrics vector sample")
	}
	n, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		return nil, err
	}
	return &n, nil
}

type ServerAvailability struct {
	EvaluatedAt      int64              `json:"evaluated_at"`
	PrimaryExpiresAt float64            `json:"primary_expires_at,omitempty"`
	Primary          string             `json:"primary,omitempty"`
	Values           map[string]float64 `json:"values"`
}

func (c *Client) ServerAvailability(ctx context.Context, at int64) (*ServerAvailability, error) {
	parts := []string{named("leader", "primary"), named(sseConnections, "sse")}
	if c.processMode {
		parts = append(parts, named("hz(sum(ticks(process_cpu_seconds_total{APP})))", "cpu_cores"),
			named("max(live(process_resident_memory_bytes{APP}))/1048576", "rss_mib"))
	} else {
		parts = append(parts, named("cpuLimit", "cpu"), named("cpuTime", "cpu_time"),
			named("memoryPercent", "memory"), named("memoryTime", "memory_time"))
	}
	for _, d := range []string{"postgres", "redis"} {
		scope := `{APP,dependency=` + strconv.Quote(d) + "}"
		t := "live(dataflux_dependency_check_last_completed_timestamp_seconds" + scope + ")"
		health := "live(dataflux_dependency_up" + scope + ")"
		// A dependency check must have been fresh when the selected scrape observed it.
		age := "(max(leader) - max(" + t + "))"
		parts = append(parts, named("max("+t+" > 0)", d+"_time"), named("max("+health+") and ("+age+" <= 45) and ("+age+" >= 0)", d))
	}
	expr := strings.Join(parts, " or ")
	if c.processMode {
		expr = c.serverTrend(expr, nil)
	} else {
		expr = c.serverExpr(withContainerCPU(withContainerMemory(expr)), nil)
	}
	rows, err := c.instant(ctx, expr, at)
	if err != nil {
		return nil, err
	}
	out := &ServerAvailability{EvaluatedAt: at, Values: map[string]float64{}}
	for _, row := range rows {
		n, err := row.number()
		if err != nil {
			return nil, err
		}
		if n != nil {
			key := row.Metric["measure"]
			out.Values[key] = *n
			if key == "primary" {
				out.Primary = row.Metric["pod"]
				out.PrimaryExpiresAt = *n + float64(c.step)
			}
		}
	}
	return out, nil
}

type RouteStat struct {
	Route          string   `json:"route"`
	QPS            *float64 `json:"qps"`
	CoveredSeconds float64  `json:"covered_seconds"`
	P95            *float64 `json:"p95"`
	Errors         *float64 `json:"errors"` // Percentage of completed requests.
}
type RoutePage struct {
	Items   []RouteStat `json:"items"`
	Total   int         `json:"total"`
	Partial bool        `json:"partial"`
}

func (c *Client) httpStats(ctx context.Context, from, to int64, byRoute bool, filter url.Values) ([]instantRow, error) {
	if !validWindow("server", from, to) {
		return nil, ErrInput
	}
	// Split only at epoch grid boundaries. The two edge buckets never use a
	// counter baseline outside the selected range.
	firstEdge := min(to, (from+c.step-1)/c.step*c.step)
	lastEdge := to / c.step * c.step
	aggregate := func(measure string) string {
		var parts []string
		edge := func(width, end int64) string {
			return fmt.Sprintf("last_over_time((%s)[1ms:1s] @ %d)", c.counterBucket(width, from, measure), end)
		}
		if firstEdge > from {
			parts = append(parts, edge(firstEdge-from, firstEdge))
		}
		if lastEdge > firstEdge {
			parts = append(parts, fmt.Sprintf("sum_over_time((%s)[%ds:%ds] @ %d)", c.counterBucket(c.step, from, measure), lastEdge-firstEdge, c.step, lastEdge))
		}
		if start := max(firstEdge, lastEdge); start < to {
			parts = append(parts, edge(to-start, to))
		}
		if len(parts) == 1 {
			return parts[0]
		}
		for i, part := range parts {
			parts[i] = fmt.Sprintf(`label_set(%s,"segment","%d")`, part, i)
		}
		return "sum without(segment)(" + strings.Join(parts, " or ") + ")"
	}
	group, buckets := "", "le"
	if byRoute {
		group, buckets = "route", "route,le"
	}
	requests := "sum by(" + group + ")(onDemandTicks(dataflux_http_requests_total{APP}))"
	errorRequests := "sum by(" + group + ")(onDemandTicks(dataflux_http_requests_total{APP,status_code=~\"5..\"}))"
	hist := "sum by(" + buckets + ")(onDemandTicks(dataflux_http_request_duration_seconds_bucket{APP}))"
	counts := "WITH (n=" + requests + ") " + strings.Join([]string{
		named("n", "count"), named(errorRequests, "errors"), named("1+0*n", "samples"),
		named("(0*n) + on() group_left() max(seconds)", "covered_seconds"),
	}, " or ")
	expr := aggregate(counts) + " or " + named("1000*histogram_quantile(0.95,"+aggregate(hist)+")", "p95")
	return c.instant(ctx, c.serverExpr(expr, filter), to)
}

func (c *Client) ServerHTTP(ctx context.Context, from, to int64) (map[string]float64, error) {
	rows, err := c.httpStats(ctx, from, to, false, nil)
	if err != nil {
		return nil, err
	}
	out := map[string]float64{}
	for _, r := range rows {
		n, err := r.number()
		if err != nil {
			return nil, err
		}
		if n != nil {
			out[r.Metric["measure"]] = *n
		}
	}
	covered := out["covered_seconds"]
	out["covered_seconds"] = covered // Report zero coverage even for an empty vector.
	if count, ok := out["count"]; ok && covered > 0 {
		out["qps"] = count / covered
		if _, ok := out["errors"]; !ok {
			out["errors"] = 0
		}
		if count > 0 {
			out["error_percent"] = 100 * out["errors"] / count
		}
	}
	out["expected_samples"] = float64((to - from + c.step - 1) / c.step)
	return out, nil
}

func (c *Client) ServerRoutes(ctx context.Context, from, to int64, filter url.Values, field string, asc bool, page int) (*RoutePage, error) {
	const size = 10
	if page < 1 || page > 10000 || (field != "qps" && field != "p95" && field != "errors") {
		return nil, ErrInput
	}
	rows, err := c.httpStats(ctx, from, to, true, filter)
	if err != nil {
		return nil, err
	}
	values := map[string]map[string]float64{}
	for _, r := range rows {
		n, err := r.number()
		if err != nil {
			return nil, err
		}
		if n == nil {
			continue
		}
		route := r.Metric["route"]
		if values[route] == nil {
			values[route] = map[string]float64{}
		}
		values[route][r.Metric["measure"]] = *n
	}
	items := make([]RouteStat, 0, len(values))
	partial := false
	for route, v := range values {
		n, ok := v["count"]
		if !ok {
			continue
		}
		covered := v["covered_seconds"]
		partial = partial || covered < float64(to-from)
		item := RouteStat{Route: route, CoveredSeconds: covered}
		if covered > 0 {
			qps := n / covered
			item.QPS = &qps
		}
		if n > 0 {
			e := 100 * v["errors"] / n
			item.Errors = &e
			if p, ok := v["p95"]; ok {
				item.P95 = &p
			}
		}
		items = append(items, item)
	}
	key := func(r RouteStat) *float64 {
		switch field {
		case "qps":
			return r.QPS
		case "errors":
			return r.Errors
		default:
			return r.P95
		}
	}
	sort.Slice(items, func(i, j int) bool {
		a, b := key(items[i]), key(items[j])
		if a == nil || b == nil {
			if a != b {
				return b == nil
			}
		} else if *a != *b {
			if asc {
				return *a < *b
			}
			return *a > *b
		}
		return items[i].Route < items[j].Route
	})
	first := min((page-1)*size, len(items))
	return &RoutePage{Items: items[first:min(first+size, len(items))], Total: len(items), Partial: partial || len(items) == 0}, nil
}

// Return a bounded directory of actual dimension values for this interval.
func (c *Client) ServerOptions(ctx context.Context, from, to int64, dimension, database string) ([]string, error) {
	if !validWindow("server", from, to) {
		return nil, ErrInput
	}
	metric := ""
	switch dimension {
	case "route", "request_kind":
		metric = "dataflux_http_requests_total"
	case "method":
		metric = "dataflux_grpc_started_total"
	case "operation":
		metric = "dataflux_database_operations_total"
	default:
		return nil, ErrInput
	}
	scope := c.scope()
	if database != "" {
		if dimension != "operation" || (database != "postgres" && database != "redis") {
			return nil, ErrInput
		}
		scope += `,database=` + strconv.Quote(database)
	}
	expr := fmt.Sprintf(`limit_offset(512,0,sort_by_label(group by(%s)(present_over_time(%s{%s}[%ds])),"%s"))`, dimension, metric, scope, to-from+c.step, dimension)
	rows, err := c.instant(ctx, expr, to)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		if s := row.Metric[dimension]; s != "" {
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out, nil
}
