package api

import (
	"fmt"
	"strings"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	resourceStore "github.com/microyahoo/dataflux/internal/resource"
	"github.com/prometheus/client_golang/prometheus"
)

type deviceMetricDefinition struct {
	help        string
	identity    string
	directional bool
	valueType   prometheus.ValueType
}

var deviceMetricDefinitions = map[string]deviceMetricDefinition{
	"block_device_available":                  {"Whether the latest block device collection is available.", "device_id", false, prometheus.GaugeValue},
	"block_device_busy_ratio":                 {"Block device busy time divided by the sample interval, clamped to [0,1].", "device_id", false, prometheus.GaugeValue},
	"block_device_io_bytes_total":             {"Cumulative block device bytes by read or write direction.", "device_id", true, prometheus.CounterValue},
	"block_device_io_operations_total":        {"Cumulative block device operations by read or write direction.", "device_id", true, prometheus.CounterValue},
	"block_device_io_time_seconds_total":      {"Cumulative block device IO busy time in seconds.", "device_id", false, prometheus.CounterValue},
	"block_device_io_bytes_per_second":        {"Block device byte rate over the latest valid sample interval.", "device_id", true, prometheus.GaugeValue},
	"block_device_io_operations_per_second":   {"Block device operation rate over the latest valid sample interval.", "device_id", true, prometheus.GaugeValue},
	"network_interface_available":             {"Whether the latest network interface collection is available.", "interface_id", false, prometheus.GaugeValue},
	"network_interface_bytes_total":           {"Cumulative interface bytes by receive or transmit direction.", "interface_id", true, prometheus.CounterValue},
	"network_interface_packets_total":         {"Cumulative interface packets by receive or transmit direction.", "interface_id", true, prometheus.CounterValue},
	"network_interface_errors_total":          {"Cumulative interface errors by receive or transmit direction.", "interface_id", true, prometheus.CounterValue},
	"network_interface_drops_total":           {"Cumulative interface drops by receive or transmit direction.", "interface_id", true, prometheus.CounterValue},
	"network_interface_bytes_per_second":      {"Interface byte rate over the latest valid sample interval.", "interface_id", true, prometheus.GaugeValue},
	"network_interface_packets_per_second":    {"Interface packet rate over the latest valid sample interval.", "interface_id", true, prometheus.GaugeValue},
	"network_interface_packet_loss_ratio":     {"Interface drops divided by packets plus drops over the latest valid sample interval.", "interface_id", true, prometheus.GaugeValue},
	"network_interface_utilization_ratio":     {"Interface receive plus transmit bit rate divided by link speed, clamped to [0,1].", "interface_id", false, prometheus.GaugeValue},
	"network_interface_speed_bits_per_second": {"Reported interface link speed in bits per second.", "interface_id", false, prometheus.GaugeValue},
}

func collectDeviceMetrics(worker *model.Worker, view resourceStore.View, descriptors map[string]*prometheus.Desc, workerURL string) ([]prometheus.Metric, error) {
	if view.Latest == nil {
		return nil, nil
	}
	sample := view.Latest
	baseLabels := []string{worker.ID, worker.Region, workerURL, worker.NodeUID, worker.IPAddress,
		strings.ToLower(strings.TrimPrefix(sample.GetEnvironment().String(), "RESOURCE_ENVIRONMENT_")),
		strings.ToLower(strings.TrimPrefix(sample.GetCgroupMode().String(), "CGROUP_MODE_"))}
	var metrics []prometheus.Metric
	emit := func(name, identity string, value float64, direction ...string) {
		labels := append(append([]string(nil), baseLabels...), identity)
		labels = append(labels, direction...)
		metrics = append(metrics, prometheus.MustNewConstMetric(descriptors[name], deviceMetricDefinitions[name].valueType, value, labels...))
	}
	unsigned := func(name, identity string, value *uint64, direction ...string) {
		if value != nil {
			emit(name, identity, float64(*value), direction...)
		}
	}
	gauge := func(name, identity string, value *float64, direction ...string) {
		if value != nil {
			emit(name, identity, *value, direction...)
		}
	}
	seenDisks := make(map[string]bool)
	for _, device := range sample.GetBlockDevices() {
		identity := device.GetDeviceId()
		if identity == "" {
			continue
		}
		if seenDisks[identity] {
			return nil, fmt.Errorf("worker %s has duplicate block device %q", worker.ID, identity)
		}
		seenDisks[identity] = true
		available := device.GetStatus().GetState() == agentv1.CollectionState_COLLECTION_STATE_AVAILABLE
		emit("block_device_available", identity, metricBool(available))
		if !available {
			continue
		}
		unsigned("block_device_io_bytes_total", identity, device.ReadBytesTotal, "read")
		unsigned("block_device_io_bytes_total", identity, device.WriteBytesTotal, "write")
		unsigned("block_device_io_operations_total", identity, device.ReadOpsTotal, "read")
		unsigned("block_device_io_operations_total", identity, device.WriteOpsTotal, "write")
		if device.IoTimeMillisecondsTotal != nil {
			emit("block_device_io_time_seconds_total", identity, float64(*device.IoTimeMillisecondsTotal)/1000)
		}
		if busy, found := view.BlockDeviceBusyRatios[identity]; found {
			emit("block_device_busy_ratio", identity, busy)
		}
		rates := view.BlockDeviceRates[identity]
		gauge("block_device_io_bytes_per_second", identity, rates.ReadBytesPerSecond, "read")
		gauge("block_device_io_bytes_per_second", identity, rates.WriteBytesPerSecond, "write")
		gauge("block_device_io_operations_per_second", identity, rates.ReadIOPS, "read")
		gauge("block_device_io_operations_per_second", identity, rates.WriteIOPS, "write")
	}
	seenInterfaces := make(map[string]bool)
	for _, network := range sample.GetNetworkInterfaces() {
		identity := network.GetInterfaceId()
		if identity == "" {
			continue
		}
		if seenInterfaces[identity] {
			return nil, fmt.Errorf("worker %s has duplicate network interface %q", worker.ID, identity)
		}
		seenInterfaces[identity] = true
		available := network.GetStatus().GetState() == agentv1.CollectionState_COLLECTION_STATE_AVAILABLE
		emit("network_interface_available", identity, metricBool(available))
		if !available {
			continue
		}
		unsigned("network_interface_bytes_total", identity, network.ReceiveBytesTotal, "receive")
		unsigned("network_interface_bytes_total", identity, network.TransmitBytesTotal, "transmit")
		unsigned("network_interface_packets_total", identity, network.ReceivePacketsTotal, "receive")
		unsigned("network_interface_packets_total", identity, network.TransmitPacketsTotal, "transmit")
		unsigned("network_interface_errors_total", identity, network.ReceiveErrorsTotal, "receive")
		unsigned("network_interface_errors_total", identity, network.TransmitErrorsTotal, "transmit")
		unsigned("network_interface_drops_total", identity, network.ReceiveDropsTotal, "receive")
		unsigned("network_interface_drops_total", identity, network.TransmitDropsTotal, "transmit")
		if network.GetLinkSpeedBitsPerSecond() > 0 {
			unsigned("network_interface_speed_bits_per_second", identity, network.LinkSpeedBitsPerSecond)
		}
		if utilization, found := view.NetworkInterfaceUtilizationRatios[identity]; found {
			emit("network_interface_utilization_ratio", identity, utilization)
		}
		rates := view.NetworkInterfaceRates[identity]
		gauge("network_interface_bytes_per_second", identity, rates.ReceiveBytesPerSecond, "receive")
		gauge("network_interface_bytes_per_second", identity, rates.TransmitBytesPerSecond, "transmit")
		gauge("network_interface_packets_per_second", identity, rates.ReceivePacketsPerSecond, "receive")
		gauge("network_interface_packets_per_second", identity, rates.TransmitPacketsPerSecond, "transmit")
		loss := view.NetworkPacketLossRates[identity]
		gauge("network_interface_packet_loss_ratio", identity, loss.Receive, "receive")
		gauge("network_interface_packet_loss_ratio", identity, loss.Transmit, "transmit")
	}
	return metrics, nil
}
