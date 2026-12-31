package api

import (
	"context"
	"fmt"
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	resourceStore "github.com/microyahoo/dataflux/internal/resource"
	"github.com/microyahoo/dataflux/internal/scheduler"
	"github.com/microyahoo/dataflux/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
)

func deviceMetricSample(sequence uint64, at time.Time) *agentv1.ResourceMetrics {
	sample := workerMetricSample(sequence, at)
	sample.CgroupMode = agentv1.CgroupMode_CGROUP_MODE_V2
	for index, device := range sample.BlockDevices {
		factor := uint64(index + 1)
		device.IoTimeMillisecondsTotal = proto.Uint64(sequence * factor * 1000)
		device.ReadBytesTotal, device.WriteBytesTotal = proto.Uint64(sequence*1000), proto.Uint64(sequence*2000)
		device.ReadOpsTotal, device.WriteOpsTotal = proto.Uint64(sequence*10), proto.Uint64(sequence*20)
	}
	sample.NetworkInterfaces = append(sample.NetworkInterfaces, proto.Clone(sample.NetworkInterfaces[0]).(*agentv1.NetworkInterfaceMetrics))
	for index, network := range sample.NetworkInterfaces {
		network.InterfaceId = fmt.Sprintf("eth%d", index)
		network.ReceiveBytesTotal = proto.Uint64(sequence * uint64(index+1) * 1000)
		network.TransmitBytesTotal = proto.Uint64(sequence * 500)
		network.ReceivePacketsTotal, network.TransmitPacketsTotal = proto.Uint64(sequence*90), proto.Uint64(sequence*180)
		network.ReceiveDropsTotal, network.TransmitDropsTotal = proto.Uint64(sequence*10), proto.Uint64(sequence*20)
		network.ReceiveErrorsTotal, network.TransmitErrorsTotal = proto.Uint64(sequence), proto.Uint64(sequence*2)
	}
	return sample
}

func newDeviceMetricServer(t *testing.T) (*Server, *model.Worker) {
	t.Helper()
	worker := &model.Worker{ID: "worker-devices", Region: "region-a", NodeUID: "node-a", IPAddress: "10.0.0.1", ConnectionState: "connected"}
	metadata := store.NewMemory()
	if err := metadata.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	server.ResourceStore = resourceStore.NewStore()
	server.ResourceStore.SetNegotiated(worker.ID, "epoch", true)
	server.ResourceStore.SetConnected(worker.ID, "epoch", true)
	return server, worker
}

func acceptDeviceMetricSample(t *testing.T, server *Server, worker *model.Worker, sample *agentv1.ResourceMetrics) {
	t.Helper()
	accepted, err := server.ResourceStore.Accept(worker.ID, "epoch", sample, time.Now().UTC())
	if err != nil || !accepted {
		t.Fatalf("accept=%t err=%v", accepted, err)
	}
}

func deviceMetricLabels(worker *model.Worker, key, identity string, direction ...string) map[string]string {
	labels := map[string]string{
		"worker_id": worker.ID, "region": worker.Region, "worker_url": "", "node_uid": worker.NodeUID, "ip_address": worker.IPAddress,
		"resource_environment": "container", "cgroup_mode": "v2", key: identity,
	}
	if len(direction) > 0 {
		labels["direction"] = direction[0]
	}
	return labels
}

func requireDeviceCounter(t *testing.T, families map[string]*dto.MetricFamily, name string, labels map[string]string, value float64) {
	t.Helper()
	family := families["dataflux_worker_"+name]
	metric := findMetric(family, labels)
	if family.GetType() != dto.MetricType_COUNTER || metric == nil || metric.GetCounter().GetValue() != value {
		t.Fatalf("counter %s labels=%v expected=%g got=%v", name, labels, value, metric)
	}
}

func TestMetricsExportsEachDeviceWithLabelsAndCounters(t *testing.T) {
	server, worker := newDeviceMetricServer(t)
	base := time.Now().UTC().Add(-5 * time.Second)
	acceptDeviceMetricSample(t, server, worker, deviceMetricSample(1, base))
	acceptDeviceMetricSample(t, server, worker, deviceMetricSample(2, base.Add(5*time.Second)))
	startWorkerMetrics(t, server)
	families := scrapeMetrics(t, server)
	for index, identity := range []string{"disk-a", "disk-b"} {
		labels := deviceMetricLabels(worker, "device_id", identity)
		requireMetricGauge(t, families, "dataflux_worker_block_device_available", labels, 1)
		requireMetricGauge(t, families, "dataflux_worker_block_device_busy_ratio", labels, float64(index+1)*.2)
		requireDeviceCounter(t, families, "block_device_io_time_seconds_total", labels, float64(index+1)*2)
		for direction, factor := range map[string]float64{"read": 1, "write": 2} {
			labels := deviceMetricLabels(worker, "device_id", identity, direction)
			requireDeviceCounter(t, families, "block_device_io_bytes_total", labels, factor*2000)
			requireDeviceCounter(t, families, "block_device_io_operations_total", labels, factor*20)
			requireMetricGauge(t, families, "dataflux_worker_block_device_io_bytes_per_second", labels, factor*200)
			requireMetricGauge(t, families, "dataflux_worker_block_device_io_operations_per_second", labels, factor*2)
		}
	}
	for index, identity := range []string{"eth0", "eth1"} {
		labels := deviceMetricLabels(worker, "interface_id", identity)
		requireMetricGauge(t, families, "dataflux_worker_network_interface_available", labels, 1)
		requireMetricGauge(t, families, "dataflux_worker_network_interface_utilization_ratio", labels, float64((index+1)*1000+500)/5000)
		requireMetricGauge(t, families, "dataflux_worker_network_interface_speed_bits_per_second", labels, 8000)
		for direction, factor := range map[string]float64{"receive": 1, "transmit": 2} {
			labels := deviceMetricLabels(worker, "interface_id", identity, direction)
			bytes := float64((index + 1) * 2000)
			if direction == "transmit" {
				bytes = 1000
			}
			requireDeviceCounter(t, families, "network_interface_bytes_total", labels, bytes)
			requireDeviceCounter(t, families, "network_interface_packets_total", labels, factor*180)
			requireDeviceCounter(t, families, "network_interface_errors_total", labels, factor*2)
			requireDeviceCounter(t, families, "network_interface_drops_total", labels, factor*20)
			requireMetricGauge(t, families, "dataflux_worker_network_interface_bytes_per_second", labels, bytes/10)
			requireMetricGauge(t, families, "dataflux_worker_network_interface_packets_per_second", labels, factor*18)
			requireMetricGauge(t, families, "dataflux_worker_network_interface_packet_loss_ratio", labels, .1)
		}
	}
	requireMetricGauge(t, families, "dataflux_worker_disk_busy_ratio", map[string]string{"worker_id": worker.ID, "region": worker.Region, "worker_url": "", "ip_address": worker.IPAddress}, .4)
	requireMetricGauge(t, families, "dataflux_worker_network_utilization_ratio", map[string]string{"worker_id": worker.ID, "region": worker.Region, "worker_url": "", "ip_address": worker.IPAddress}, .5)
	for name := range deviceMetricDefinitions {
		if families["dataflux_worker_"+name] == nil {
			t.Errorf("device metric %s not exercised", name)
		}
	}
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(server.metrics)
	if _, err := registry.Gather(); err != nil {
		t.Fatal(err)
	}
}

func TestMetricsDeviceLatestSampleValidity(t *testing.T) {
	for _, scenario := range []string{"idle", "reset", "missing", "unavailable", "removed", "missing speed", "first sample"} {
		t.Run(scenario, func(t *testing.T) {
			server, worker := newDeviceMetricServer(t)
			base := time.Now().UTC().Add(-10 * time.Second)
			if scenario != "first sample" {
				acceptDeviceMetricSample(t, server, worker, deviceMetricSample(1, base))
				acceptDeviceMetricSample(t, server, worker, deviceMetricSample(2, base.Add(5*time.Second)))
				startWorkerMetrics(t, server)
				server.StopMetrics()
			}
			sample := deviceMetricSample(2, base.Add(10*time.Second))
			sample.ResourceSequence = 3
			switch scenario {
			case "reset":
				sample = deviceMetricSample(0, base.Add(10*time.Second))
				sample.ResourceSequence = 3
			case "missing":
				sample.BlockDevices[0] = &agentv1.BlockDeviceMetrics{DeviceId: "disk-a", Status: sample.BlockDevices[0].Status}
				sample.NetworkInterfaces[0] = &agentv1.NetworkInterfaceMetrics{InterfaceId: "eth0", Status: sample.NetworkInterfaces[0].Status}
			case "unavailable":
				status := &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE}
				sample.BlockDevices[0].Status, sample.NetworkInterfaces[0].Status = status, status
			case "removed":
				sample.BlockDevices, sample.NetworkInterfaces = sample.BlockDevices[1:], sample.NetworkInterfaces[1:]
			case "missing speed":
				sample.NetworkInterfaces[0].LinkSpeedBitsPerSecond = nil
			}
			acceptDeviceMetricSample(t, server, worker, sample)
			startWorkerMetrics(t, server)
			families := scrapeMetrics(t, server)
			for name, definition := range deviceMetricDefinitions {
				identity, direction := "disk-a", "read"
				if definition.identity == "interface_id" {
					identity, direction = "eth0", "receive"
				}
				labels := deviceMetricLabels(worker, definition.identity, identity)
				if definition.directional {
					labels["direction"] = direction
				}
				isAvailable := name == "block_device_available" || name == "network_interface_available"
				isSpeed := name == "network_interface_speed_bits_per_second"
				isDerived := definition.valueType == prometheus.GaugeValue && !isAvailable && !isSpeed
				omit := scenario == "removed" || (scenario == "missing" || scenario == "unavailable") && !isAvailable ||
					(scenario == "reset" || scenario == "first sample") && isDerived ||
					scenario == "missing speed" && (isSpeed || name == "network_interface_utilization_ratio") ||
					(scenario == "idle" || scenario == "missing speed") && name == "network_interface_packet_loss_ratio"
				metric := findMetric(families["dataflux_worker_"+name], labels)
				if omit {
					if metric != nil {
						t.Errorf("%s retained %s: %v", scenario, name, metric)
					}
					continue
				}
				if metric == nil {
					t.Errorf("%s missing %s", scenario, name)
					continue
				}
				if isAvailable {
					requireMetricGauge(t, families, "dataflux_worker_"+name, labels, metricBool(scenario != "unavailable"))
				} else if scenario == "idle" && isDerived {
					requireMetricGauge(t, families, "dataflux_worker_"+name, labels, 0)
				} else if scenario == "reset" && definition.valueType == prometheus.CounterValue {
					requireDeviceCounter(t, families, name, labels, 0)
				}
			}
		})
	}
}

func TestMetricsDeviceIdentityAndLifecycle(t *testing.T) {
	server, worker := newDeviceMetricServer(t)
	sample := deviceMetricSample(1, time.Now().UTC())
	sample.BlockDevices[0].DeviceId = "disk\"\\\n"
	sample.NetworkInterfaces[0].InterfaceId = "eth\"\\\n"
	sample.BlockDevices = append(sample.BlockDevices, nil, &agentv1.BlockDeviceMetrics{})
	sample.NetworkInterfaces = append(sample.NetworkInterfaces, nil, &agentv1.NetworkInterfaceMetrics{})
	acceptDeviceMetricSample(t, server, worker, sample)
	startWorkerMetrics(t, server)
	families := scrapeMetrics(t, server)
	requireDeviceCounter(t, families, "block_device_io_bytes_total", deviceMetricLabels(worker, "device_id", "disk\"\\\n", "read"), 1000)
	requireDeviceCounter(t, families, "network_interface_bytes_total", deviceMetricLabels(worker, "interface_id", "eth\"\\\n", "receive"), 1000)
	if len(families["dataflux_worker_block_device_available"].GetMetric()) != 2 || len(families["dataflux_worker_network_interface_available"].GetMetric()) != 2 {
		t.Fatal("empty device IDs produced metrics")
	}
	server.StopMetrics()
	if err := server.Store.DeleteWorker(worker.ID); err != nil {
		t.Fatal(err)
	}
	startWorkerMetrics(t, server)
	families = scrapeMetrics(t, server)
	for name := range deviceMetricDefinitions {
		if families["dataflux_worker_"+name] != nil {
			t.Errorf("deleted worker retained %s", name)
		}
	}
}

func TestMetricsDuplicateDeviceIDsFailCollection(t *testing.T) {
	for _, kind := range []string{"disk", "network"} {
		t.Run(kind, func(t *testing.T) {
			server, worker := newDeviceMetricServer(t)
			sample := deviceMetricSample(1, time.Now().UTC())
			if kind == "disk" {
				sample.BlockDevices[1].DeviceId = sample.BlockDevices[0].DeviceId
			} else {
				sample.NetworkInterfaces[1].InterfaceId = sample.NetworkInterfaces[0].InterfaceId
			}
			acceptDeviceMetricSample(t, server, worker, sample)
			server.StartMetrics(context.Background(), true)
			t.Cleanup(server.StopMetrics)
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				families := scrapeMetrics(t, server)
				if findMetric(families["dataflux_metrics_snapshot_errors_total"], map[string]string{"collector": "worker"}).GetCounter().GetValue() > 0 {
					if families["dataflux_worker_connected"] != nil {
						t.Fatal("duplicate devices published a partial snapshot")
					}
					return
				}
				time.Sleep(time.Millisecond)
			}
			t.Fatal("duplicate device IDs did not fail collection")
		})
	}
}

func TestMetricsDeviceSeriesAtCollectionLimits(t *testing.T) {
	server, worker := newDeviceMetricServer(t)
	base := time.Now().UTC().Add(-5 * time.Second)
	for sequence := uint64(1); sequence <= 2; sequence++ {
		sample := deviceMetricSample(sequence, base.Add(time.Duration(sequence-1)*5*time.Second))
		disk, network := sample.BlockDevices[0], sample.NetworkInterfaces[0]
		sample.BlockDevices, sample.NetworkInterfaces = nil, nil
		for index := 0; index < 64; index++ {
			device := proto.Clone(disk).(*agentv1.BlockDeviceMetrics)
			device.DeviceId = fmt.Sprintf("disk-%d", index)
			sample.BlockDevices = append(sample.BlockDevices, device)
		}
		for index := 0; index < 32; index++ {
			device := proto.Clone(network).(*agentv1.NetworkInterfaceMetrics)
			device.InterfaceId = fmt.Sprintf("eth%d", index)
			sample.NetworkInterfaces = append(sample.NetworkInterfaces, device)
		}
		acceptDeviceMetricSample(t, server, worker, sample)
	}
	startWorkerMetrics(t, server)
	families := scrapeMetrics(t, server)
	series := 0
	for name := range deviceMetricDefinitions {
		series += len(families["dataflux_worker_"+name].GetMetric())
	}
	if series != 64*11+32*17 {
		t.Fatalf("device series=%d, want 1248", series)
	}
}
