// Fixed MetricsQL catalog for the administrator's service monitor.
package monitoring

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

type ServerPanel struct {
	ID      string   `json:"id"`
	GroupID string   `json:"group_id"`
	Group   string   `json:"group"`
	Title   string   `json:"title"`
	Unit    string   `json:"unit"`
	Filters []string `json:"filters,omitempty"`
	expr    string
}

const sseConnections = `max(live(dataflux_sse_subscriptions{APP}))`

var ServerPanels = serverCatalog()

func serverCatalog() []ServerPanel {
	var panels []ServerPanel
	groups := map[string]string{"runtime": "运行时", "http": "HTTP 请求", "grpc": "gRPC", "database": "数据库与连接池", "traffic": "网络流量"}
	add := func(group, id, title, unit, expr string, filters ...string) {
		panels = append(panels, ServerPanel{id, group, groups[group], title, unit, filters, expr})
	}
	add("runtime", "cpu", "CPU 使用率", "%", withContainerCPU(named("cpuRequest", "占 Request")+" or "+named("cpuLimit", "占 Limit")))
	add("runtime", "memory", "内存使用率（工作集占上限）", "%", withContainerMemory("memoryPercent"))
	add("runtime", "rss", "进程内存用量", "MiB", named("max(live(process_resident_memory_bytes{APP}))/1048576", "常驻内存")+" or "+named("max(live(go_memstats_heap_alloc_bytes{APP}))/1048576", "Go 堆"))
	add("runtime", "goroutines", "Go 协程数", "个", "max(live(go_goroutines{APP}))")
	add("runtime", "cpu-cores", "进程 CPU 使用核数", "核", counterRate("", "ticks(process_cpu_seconds_total{APP})"))
	add("runtime", "fds", "打开的文件描述符", "个", "max(live(process_open_fds{APP}))")

	requests := "dataflux_http_requests_total{APP}"
	httpFilters := []string{"route", "request_kind"}
	add("http", "qps", "HTTP 请求吞吐", "请求/s", counterRate("", "onDemandTicks("+requests+")"), httpFilters...)
	// ServerHistory uses the raw scrape peaks for this panel.
	add("http", "api-peak", "API 并发请求数", "个", "")
	add("http", "route-qps", "各接口请求吞吐", "请求/s", counterRate("method,route", "onDemandTicks("+requests+")"), httpFilters...)
	add("http", "status", "HTTP 响应状态", "请求/s", counterRate("status_code", "onDemandTicks("+requests+")"), httpFilters...)
	for _, item := range []struct{ id, title, code string }{{"5xx", "服务端错误率（5xx）", "5.."}, {"4xx", "客户端错误率（4xx）", "4.."}} {
		// Rank routes per point, after aggregating methods and status codes.
		// The overall rate must include errors outside the tooltip's top five.
		expr := fmt.Sprintf(`WITH (
			requests=sum(roll15(dataflux_http_requests_total{APP})),
			failures=sum by(route)(roll15(dataflux_http_requests_total{APP,status_code=~%q})) > 0
		) (100 * ((sum(failures) or 0*requests) / (requests > 0)))
			or label_set(topk(5, failures), "history_meta", "error_route")
			or label_set(count(failures), "history_meta", "error_route_count")`, item.code)
		add("http", item.id, item.title, "%", expr, httpFilters...)
	}
	for _, q := range []string{"95", "99"} {
		add("http", "latency-"+q, "接口耗时 P"+q, "ms", quantile(q, "method,route", counterRate("le,method,route", "onDemandTicks(dataflux_http_request_duration_seconds_bucket{APP})")), httpFilters...)
	}
	add("http", "sse", "SSE 事件订阅连接数", "个", sseConnections)
	add("http", "transfers", "进行中的上传与导出请求数", "个", `sum(live(dataflux_http_requests_in_flight{APP,request_kind="transfer"}))`)
	writeErrors := "dataflux_http_response_errors_total{APP}"
	writeRate := counterRate("stage,error_type", "onDemandTicks("+writeErrors+")")
	// The exporter creates this counter on the first write failure. Only infer
	// zero from covered HTTP intervals, never from an unobservable counter delta.
	noWrites := "(0 * " + counterRate("", "onDemandTicks("+requests+")") + ") unless on() count(last_over_time(" + writeErrors + "[5m]))"
	add("http", "write-errors", "HTTP 响应写入失败速率", "次/s", writeRate+" or "+named(noWrites, "未记录写入失败"), httpFilters...)
	add("http", "kind-qps", "按请求类型统计 QPS", "请求/s", counterRate("request_kind", "onDemandTicks("+requests+")"), "request_kind")

	add("grpc", "rpc-rate", "gRPC 调用速率", "请求/s", counterRate("method,rpc_type", "onDemandTicks(dataflux_grpc_started_total{APP})"), "method")
	add("grpc", "rpc-active", "进行中的 gRPC 调用数", "个", grouped("sum", "method,rpc_type", "live(dataflux_grpc_active{APP})"), "method")
	add("grpc", "rpc-connections", "gRPC 底层连接数", "个", "sum(live(dataflux_grpc_connections{APP}))")
	add("grpc", "rpc-connect", "gRPC 新建连接速率", "次/s", counterRate("", "ticks(dataflux_grpc_connections_total{APP})"))
	add("grpc", "rpc-messages", "gRPC 消息收发速率", "次/s", counterRate("method,direction", "onDemandTicks(dataflux_grpc_messages_total{APP})"), "method")
	wire := func(metric, label string) string {
		rate := counterRate("method,direction", "onDemandTicks(dataflux_grpc_"+metric+"_bytes_total{APP})")
		return `label_join(label_set(` + rate + `/1048576,"kind",` + strconv.Quote(label) + `),"measure"," · ","kind","method","direction")`
	}
	add("grpc", "rpc-bytes", "gRPC 消息与帧吞吐", "MiB/s", wire("message", "消息")+" or "+wire("wire", "帧"), "method")

	for _, db := range []string{"postgres", "redis"} {
		title := map[string]string{"postgres": "PostgreSQL", "redis": "Redis"}[db]
		scope := `APP,database=` + strconv.Quote(db)
		ops := scope + `,operation!~"acquire|connect|prepare"`
		dbAdd := func(id, label, unit, expr string, filters ...string) {
			add("database", db+"-"+id, title+" "+label, unit, expr, filters...)
		}
		dbAdd("ops", "操作速率", "次/s", counterRate("pool,operation", "onDemandTicks(dataflux_database_operations_total{"+ops+"})"), "operation")
		dbAdd("errors", "错误速率", "次/s", counterRate("pool,operation,error_type", "onDemandTicks(dataflux_database_errors_total{"+scope+"})"), "operation")
		for _, q := range []string{"95", "99"} {
			dbAdd("p"+q, "操作耗时 P"+q, "ms", quantile(q, "pool,operation", counterRate("le,pool,operation", "onDemandTicks(dataflux_database_operation_duration_seconds_bucket{"+ops+"})")), "operation")
		}
		pool := func(name string) string { return "dataflux_database_pool_" + name + "{" + scope + "}" }
		dbAdd("connections", "连接数", "个", grouped("max", "pool,state", "live("+pool("connections")+")"))
		dbAdd("limit", "连接池配置", "个", grouped("max", "pool", "live("+pool("limit")+")"))
		dbAdd("waits", "连接池等待速率", "次/s", counterRate("pool", "ticks("+pool("waits_total")+")"))
		if db == "postgres" {
			dbAdd("acquire", "获取连接耗时 P95", "ms", quantile("95", "pool", counterRate("le,pool", `onDemandTicks(dataflux_database_operation_duration_seconds_bucket{`+scope+`,operation="acquire"})`)))
			dbAdd("timeouts", "连接获取取消速率", "次/s", counterRate("pool", "ticks("+pool("timeouts_total")+")"))
		} else {
			dbAdd("timeouts", "等待连接超时速率", "次/s", counterRate("pool", "ticks("+pool("timeouts_total")+")"))
			dbAdd("pending", "等待请求数", "个", grouped("sum", "pool", "live("+pool("pending_requests")+")"))
			wait := counterRate("pool", "ticks("+pool("wait_duration_seconds_total")+")")
			n := counterRate("pool", "ticks("+pool("waits_total")+")")
			dbAdd("wait-ms", "平均连接等待", "ms", seriesName("1000*("+wait+"/("+n+" > 0) or (("+wait+" == 0) and ("+n+" == 0)))", "pool"))
		}
	}
	for _, d := range []struct{ dir, title string }{{"receive", "Server 接收流量"}, {"transmit", "Server 发送流量"}} {
		m := "container_network_" + d.dir + `_bytes_total{KUBE,job="kubelet",metrics_path="/metrics/cadvisor",interface!="lo"}`
		add("traffic", "net-"+d.dir, d.title, "MiB/s", grouped("max", "interface", "networkRate("+m+")/1048576"))
	}
	return panels
}

func named(expr, name string) string {
	return "label_set((" + expr + "),\"measure\"," + strconv.Quote(name) + ")"
}

// Use the longest lookback wholly inside this lease. A promoted standby can
// already have five minutes of CPU samples, unlike a newly started Pod.
// increase_prometheus excludes the sample preceding the selected range.
func withContainerCPU(expr string) string {
	return `WITH (
		usage=container_cpu_usage_seconds_total{RESOURCE,job="kubelet",metrics_path="/metrics/cadvisor",cpu=~"total|"},
		quota=container_spec_cpu_quota{RESOURCE,job="kubelet",metrics_path="/metrics/cadvisor"},
		period=container_spec_cpu_period{RESOURCE,job="kubelet",metrics_path="/metrics/cadvisor"},
		requested=kube_pod_container_resource_requests{RESOURCE,resource="cpu"},
		limitRule=k8s_container_rate_cpu_core_used_limit{RESOURCE},
		requestRule=k8s_container_rate_cpu_core_used_request{RESOURCE},
		cpuRate(samples)=(increase_prometheus(samples) / ((tlast_over_time(samples)-tfirst_over_time(samples)) > 0))
			and (tfirst_over_time(samples) >= on(cluster,namespace,pod) group_left() termStart),
		cores=(cpuRate(usage[5m]) or cpuRate(usage[2m]) or cpuRate(usage[1m])) and rule(usage),
		capacity=((rule(quota)>0)/(rule(period)>0)) and (tlast_over_time(quota[3m]) == tlast_over_time(period[3m])),
		percent(cap)=100*cores / on(cluster,namespace,pod,container) group_left() (cap>0),
		rawLimit=percent(capacity),
		cpuLimit=max(rawLimit) or max(rule(limitRule)),
		cpuTime=max(tlast_over_time(usage[3m]) and rawLimit) or max(tlast_over_time(limitRule[3m]) and rule(limitRule)),
		cpuRequest=max(percent(rule(requested))) or max(rule(requestRule))
	) ` + expr
}

// Prefer a single cAdvisor scrape for the working set and hard limit. The
// platform recording rule can arrive minutes later and carries its own clock.
func withContainerMemory(expr string) string {
	return `WITH (
		w=container_memory_working_set_bytes{RESOURCE,job="kubelet",metrics_path="/metrics/cadvisor"},
		l=container_spec_memory_limit_bytes{RESOURCE,job="kubelet",metrics_path="/metrics/cadvisor"},
		recorded=k8s_container_rate_mem_no_cache_limit{RESOURCE},
		raw=(100*rule(w)/(rule(l)>0)) and (rule(l)<9223372036854771712) and (tlast_over_time(w[3m]) == tlast_over_time(l[3m])),
		memoryPercent=max(raw) or max(rule(recorded)),
		memoryTime=max(tlast_over_time(w[3m]) and raw) or max(tlast_over_time(recorded[3m]) and rule(recorded))
	) ` + expr
}

func seriesName(expr, labels string) string {
	if labels == "" {
		return expr
	}
	return `label_join((` + expr + `),"measure"," · ","` + strings.ReplaceAll(labels, ",", `","`) + `")`
}

func grouped(op, labels, expr string) string {
	return seriesName(op+" by("+labels+") ("+expr+")", labels)
}

// Aggregate each observed interval before dividing by its coverage. This gives
// one denominator per plotted group, even if the primary changes mid-window.
func counterRate(labels, delta string) string {
	return seriesName("hz(sum by("+labels+")("+delta+"))", labels)
}

func quantile(q, labels, metric string) string {
	keys := "le"
	if labels != "" {
		keys += "," + labels
	}
	return seriesName("1000*histogram_quantile(0."+q+",sum by("+keys+")("+metric+"))", labels)
}

// Elect one fresh scrape at each evaluation time. Keep instance identity until
// after matching each application sample; join independent K8s rules by pod.
// Before the lease gauge was exported, an enabled Worker collector also proved leadership.
// A newly created event counter starts at zero if a successful previous
// scrape belongs to the same lease. Network traffic from cAdvisor requires
// five minutes of confirmed leadership.
func (c *Client) serverExpr(expr string, filters url.Values) string {
	app := c.scope()
	for _, key := range []string{"route", "request_kind", "method", "operation"} {
		if value := filters.Get(key); value != "" {
			app += "," + key + "=" + strconv.Quote(value)
		}
	}
	kube := `namespace="dataflux",cluster=` + strconv.Quote(c.cluster) + `,pod!=""`
	expr = strings.NewReplacer("APP", app, "RESOURCE", kube+`,container=~"dataflux|dataflux-server"`, "KUBE", kube).Replace(expr)
	scope := c.scope() + `,pod!=""`
	// Include a role observation at or before the beginning of the lookback.
	// Both rollups use the same grid, even when the display window is off-grid.
	confirmedSince := func(seconds int64) string {
		window := fmt.Sprintf("[%ds:%ds]", seconds+c.step, c.step)
		return fmt.Sprintf("min_over_time((leader)%s) and (count_over_time((leader)%s) == %d) and leader", window, window, seconds/c.step+1)
	}
	return fmt.Sprintf(`WITH (
	u=up{%[1]s}, role=dataflux_server_is_leader{%[1]s},
	legacy=dataflux_metrics_collector_enabled{%[1]s,collector="worker"},
	scrape=tlast_over_time(u[%[2]ds]),
	primary(m)=(last_over_time(m[%[2]ds]) == 1) and (tlast_over_time(m[%[2]ds]) == on(instance,pod) group_left() scrape),
	candidates=(scrape and (last_over_time(u[%[2]ds]) == 1) and (time()-scrape < %[2]d))
	and on(instance,pod) (primary(role) or on(instance,pod) primary(legacy)),
	newest=candidates == on() group_left() max(candidates),
	leader=newest and on() (count(newest)==1),
	live(m)=last_over_time(m[%[2]ds]) and (tlast_over_time(m[%[2]ds]) == on(instance,pod) group_left() leader),
	resource(m)=(last_over_time(m[3m]) and (time()-tlast_over_time(m[3m]) < 180)) and on(cluster,namespace,pod) leader,
	leaseStart=live(dataflux_server_leader_since_timestamp_seconds{%[1]s}) > 0,
	termStart=leaseStart or on(instance,pod) (%[4]s) or on(instance,pod) leader,
	inTerm(stamp)=stamp >= on(instance,pod) group_left() (leaseStart or on(instance,pod) (0*leader)),
	rule(m)=resource(m) and (tlast_over_time(m[3m]) >= on(cluster,namespace,pod) group_left() termStart) and on(cluster,namespace,pod) (count by(cluster,namespace,pod)(resource(m)) == 1),
	stable=inTerm((%[5]s)),
	networkRate(m)=(increase_prometheus(m[5m]) / ((tlast_over_time(m[5m])-tfirst_over_time(m[5m])) > 0))
	and resource(m) and on(cluster,namespace,pod) stable
	) %[3]s`, scope, c.step, expr, confirmedSince(180), confirmedSince(300))
}

// Use the last healthy scrape before the bucket as the baseline when
// attributable. Otherwise start at its first healthy in-window scrape.
// A counter created after either baseline contributes its initial value.
func (c *Client) counterBucket(width, from int64, expr string) string {
	return fmt.Sprintf(`WITH (
		prior(m)=tlast_over_time(m[%[1]ds] offset %[2]ds),
		before=inTerm((leader offset %[2]ds) == prior(u)) >= %[3]d,
		healthy=(min_over_time(u[%[2]ds]) == 1) and on(instance,pod)
			((min_over_time(role[%[2]ds]) == 1) or on(instance,pod) (min_over_time(legacy[%[2]ds]) == 1)),
		first=inTerm(tfirst_over_time(u[%[2]ds])) and healthy,
		base=(before or first) and on(instance,pod) healthy,
		seconds=(leader-base) > 0,
		inside(m)=increase_prometheus(m[%[2]ds]) or (0*first_over_time(m[%[2]ds])),
		initial(m)=tfirst_over_time(m[%[2]ds]),
		observed(m)=(increase(m[%[2]ds]) and (prior(m) == on(instance,pod) group_left() base))
			or (inside(m) and (initial(m) == on(instance,pod) group_left() base)),
		newCounter(m)=((first_over_time(m[%[2]ds])+inside(m)) and (initial(m) > on(instance,pod) group_left() base)),
		sampled(m)=live(m) and on(instance,pod) seconds,
		ticks(m)=observed(m) and sampled(m),
		onDemandTicks(m)=(observed(m) or newCounter(m)) and sampled(m)) %[4]s`, c.step, width, from, expr)
}

// Evaluate counter rates on scrape buckets even when the plotted grid is coarser.
func (c *Client) serverTrend(expr string, params url.Values) string {
	rollups := fmt.Sprintf(`WITH (
		elapsed(d)=(0*d) + on() group_left() max(seconds),
		hz(d)=(sum_over_time((d)[5m:%[1]ds])/sum_over_time((elapsed(d))[5m:%[1]ds])) and on() leader,
		roll15(m)=sum_over_time((onDemandTicks(m))[15m:%[1]ds]) and on() leader
	) %[2]s`, c.step, expr)
	return c.serverExpr(c.counterBucket(c.step, 0, rollups), params)
}

func (c *Client) ServerHistory(ctx context.Context, panel string, params url.Values, from, to int64) (*History, error) {
	if !validWindow("server", from, to) {
		return nil, ErrInput
	}
	for _, p := range ServerPanels {
		if p.ID != panel {
			continue
		}
		for key, values := range params {
			if !slices.Contains(p.Filters, key) || len(values) != 1 || len(values[0]) > 512 {
				return nil, ErrInput
			}
		}
		if p.ID == "api-peak" {
			return c.apiPeaks(ctx, from, to)
		}
		first, step, _ := c.historyGrid(from, to)
		return c.readHistory(ctx, c.serverTrend(p.expr, params), p.Title, first, to, step, false)
	}
	return nil, ErrInput
}
