// Package monitoring serves the fixed history queries used by the DataFlux UI.
package monitoring

import (
	"fmt"
	"strconv"
	"strings"
)

type WorkerPanel struct {
	ID      string `json:"id"`
	GroupID string `json:"group_id"`
	Group   string `json:"group"`
	Title   string `json:"title"`
	Unit    string `json:"unit"`
	Network bool   `json:"network,omitempty"`
	domain  string
	metrics []workerMeasure
}

type workerMeasure struct {
	name  string
	label string
}

var WorkerPanels = []WorkerPanel{
	{"cpu", "cpu", "CPU", "CPU 使用率", "%", false, "cpu", []workerMeasure{{"cpu_utilization_ratio", ""}}},
	{"cpu-capacity", "cpu", "CPU", "CPU 使用与容量", "核", false, "", []workerMeasure{{"cpu_usage_cores", "使用"}, {"cpu_capacity_cores", "容量"}}},
	{"memory", "mem", "内存", "内存使用率", "%", false, "memory", []workerMeasure{
		{"memory_utilization_ratio", "使用率（服务 WSS 或宿主机）"},
		{"service_memory_current_ratio", "服务总用量 / 上限"},
	}},
	{"memory-capacity", "mem", "内存", "内存使用与容量", "GiB", false, "memory", []workerMeasure{
		{"memory_usage_bytes", "使用"},
		{"memory_capacity_bytes", "容量"},
	}},
	{"memory-service", "mem", "内存", "服务内存用量", "GiB", false, "", []workerMeasure{
		{"service_memory_current_bytes", "服务总用量（含缓存）"},
		{"service_memory_working_set_bytes", "服务工作集（WSS）"},
		{"rclone_resident_memory_bytes", "rclone 进程 RSS"},
	}},
	{"memory-cache", "mem", "内存", "文件系统缓存（Page Cache）", "GiB", false, "", []workerMeasure{
		{"service_memory_cache_bytes", "服务缓存"},
		{"host_memory_cache_bytes", "宿主机缓存"},
	}},
	{"load", "load", "主机负载", "宿主机负载", "", false, "", []workerMeasure{{"host_load1", "1 分钟平均负载"}, {"cpu_capacity_cores", "CPU 可用核数（核）"}}},
	{"shards", "transfer", "传输分片", "工作节点传输分片数", "个", false, "business", []workerMeasure{{"transferring_shards", ""}}},
	{"speed", "transfer", "传输分片", "工作节点传输速度", "MiB/s", false, "business", []workerMeasure{{"transfer_speed_bytes_per_second", ""}}},
	{"network-bytes", "net", "网络接口", "网卡收发流量", "MiB/s", true, "network", []workerMeasure{{"network_interface_bytes_per_second", ""}}},
	{"network-packets", "net", "网络接口", "网卡收发包速率", "包/s", true, "network", []workerMeasure{{"network_interface_packets_per_second", ""}}},
	{"network-loss", "net", "网络接口", "网卡丢包率", "%", true, "network", []workerMeasure{{"network_interface_packet_loss_ratio", ""}}},
	{"network-utilization", "net", "网络接口", "网卡链路利用率", "%", true, "network", []workerMeasure{{"network_interface_utilization_ratio", ""}}},
}

func (c *Client) scope() string {
	return `namespace="dataflux",job="dataflux-metrics",cluster=` + strconv.Quote(c.cluster)
}

// All components of a sample must originate from the same scrape of the
// same target. Align freshness to scrape time, even on a coarser display grid.
func (c *Client) workerQuery(p WorkerPanel, workerID, nic string) string {
	const target = "cluster,environment,namespace,job,instance"
	scope := c.scope()
	worker := ",worker_id=" + strconv.Quote(workerID)
	device := worker
	if nic != "" {
		device += ",interface_id=" + strconv.Quote(nic)
	}
	collector := "worker"
	if p.domain == "business" {
		collector = "business"
	}
	scopeCollector := ",collector=" + strconv.Quote(collector)
	selector := func(name, labels string) string { return name + "{" + scope + labels + "}[" + c.scrapeWindow + "]" }
	stamp := "tlast_over_time(" + selector("up", "") + ")"
	sample := func(name, labels string) string {
		s := selector(name, labels)
		return "(last_over_time(" + s + ") and (tlast_over_time(" + s + ") == on(" + target + ") group_left() " + stamp + "))"
	}
	last := sample("dataflux_metrics_snapshot_last_success_timestamp_seconds", scopeCollector)
	age := "(" + stamp + " - on(" + target + ") group_right() " + last + ")"
	// Choose one leader per evaluation time before checking worker-specific
	// measurements. Missing data on the new leader must not revive the old one.
	leader := sample("dataflux_metrics_collector_enabled", scopeCollector) + " == 1"
	definitions := []string{
		"scraped = " + stamp,
		fmt.Sprintf("candidates = scraped and on(%s) (%s) and on(%s) (%s == 1) and (time() - scraped < %d)", target, leader, target, sample("up", ""), c.step),
		"newest = candidates == on() group_left() max(candidates)",
		"chosen = newest and on() (count(newest) == 1)",
	}
	// This bounds collector snapshot age at scrape time. transfer_speed_max_age applies to Agent progress reports.
	gates := []string{"chosen", age + " >= 0", age + " <= 30"}
	if p.domain == "business" {
		gates = append(gates, sample("dataflux_business_observation_valid", "")+" == 1")
		if p.ID == "speed" {
			gates = append(gates, sample("dataflux_worker_transfer_speed_observable", worker)+" == 1")
		}
	} else {
		gates = append(gates, sample("dataflux_worker_connected", worker)+" == 1", sample("dataflux_worker_resource_sample_state", worker+`,state="fresh"`)+" == 1")
	}
	var parts, eligible []string
	for i, metric := range p.metrics {
		v := sample("dataflux_worker_"+metric.name, device)
		if p.Network {
			v = "(" + v + " and on(" + target + ",worker_id,region,interface_id) (" + sample("dataflux_worker_network_interface_available", device) + " == 1))"
		}
		// A valid current/limit pair does not require a working-set sample.
		if p.domain != "" && !p.Network && p.domain != "business" && metric.name != "service_memory_current_ratio" {
			domain := sample("dataflux_worker_resource_domain_state", worker+",domain="+strconv.Quote(p.domain)+`,state="available"`)
			v = "(" + v + " and on(" + target + ") (" + domain + " == 1))"
		}
		for _, gate := range gates {
			v = "(" + v + " and on(" + target + ") (" + gate + "))"
		}
		alias := fmt.Sprintf("eligible%d", i)
		definitions = append(definitions, alias+" = "+v)
		eligible = append(eligible, alias)
		v = "max by(interface_id,direction) (" + alias + ")"
		switch p.Unit {
		case "%":
			v += " * 100"
		case "MiB/s":
			v += " / 1048576"
		case "GiB":
			v += " / 1073741824"
		}
		if metric.label != "" {
			v = named(v, metric.label)
		}
		parts = append(parts, "("+v+")")
	}
	// Carry the raw scrape timestamp for the latest valid point in the
	// returned chart, including its worker, device and measurement gates.
	latest := fmt.Sprintf(`label_set(max(chosen and on(%s) (%s)), "history_meta", "last_sample")`, target, strings.Join(eligible, " or "))
	parts = append(parts, latest)
	return "WITH (" + strings.Join(definitions, ",") + ") " + strings.Join(parts, " or ")
}
