package api

import (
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
	"google.golang.org/protobuf/types/known/timestamppb"
)

func filesystemMetricFixture() *agentv1.FilesystemMetrics {
	return &agentv1.FilesystemMetrics{
		FilesystemId: "fs-0", Path: "/", Role: "root", FilesystemType: "ext4", MountSource: "/dev/sda1", MountPoint: "/",
		Status:     &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_AVAILABLE},
		TotalBytes: proto.Uint64(1000), AvailableBytes: proto.Uint64(600),
	}
}

func gatherFilesystemMetrics(t *testing.T, worker *model.Worker, sample *agentv1.ResourceMetrics) (map[string]*dto.MetricFamily, bool, error) {
	t.Helper()
	descriptors := map[string]*prometheus.Desc{}
	var descriptorList []*prometheus.Desc
	for name, help := range filesystemMetricDescriptions {
		descriptors[name] = prometheus.NewDesc("dataflux_worker_"+name, help, filesystemMetricLabels, nil)
		descriptorList = append(descriptorList, descriptors[name])
	}
	metrics, complete, err := collectFilesystemMetrics(worker, resourceStore.View{Latest: sample}, descriptors, "https://dataflux.example/#/workers/"+worker.ID)
	if err != nil {
		return nil, complete, err
	}
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(testBusinessSnapshot{metrics: metrics, descriptors: descriptorList})
	families, err := registry.Gather()
	result := map[string]*dto.MetricFamily{}
	for _, family := range families {
		result[family.GetName()] = family
	}
	return result, complete, err
}

func TestFilesystemCapacityIdentity(t *testing.T) {
	worker := &model.Worker{ID: "worker-a", NodeUID: "node-a"}
	filesystem := filesystemMetricFixture()
	local, kind := filesystemCapacityIdentity(worker, filesystem)
	if local == "" || kind != "node_device" {
		t.Fatalf("local identity=%q kind=%q", local, kind)
	}
	filesystem.Path, filesystem.MountPoint, filesystem.FilesystemId = "/data", "/data", "alias"
	alias, _ := filesystemCapacityIdentity(&model.Worker{ID: "worker-b", NodeUID: "node-a"}, filesystem)
	otherNode, _ := filesystemCapacityIdentity(&model.Worker{ID: "worker-c", NodeUID: "node-b"}, filesystem)
	if alias != local || otherNode == local {
		t.Fatal("local filesystem identity does not distinguish nodes or deduplicate mounts")
	}
	filesystem.FilesystemType, filesystem.MountSource = "nfs4", "server:/export"
	shared, kind := filesystemCapacityIdentity(worker, filesystem)
	filesystem.FilesystemType = "nfs"
	otherShared, _ := filesystemCapacityIdentity(&model.Worker{ID: "worker-b", NodeUID: "node-b"}, filesystem)
	if shared == "" || shared != otherShared || kind != "shared_source" {
		t.Fatal("shared NFS observations do not deduplicate across nodes")
	}
	for _, source := range []string{"", "overlay"} {
		filesystem.FilesystemType, filesystem.MountSource = "overlay", source
		if identity, kind := filesystemCapacityIdentity(worker, filesystem); identity != "" || kind != "unresolved" {
			t.Fatal("unresolved filesystem received a guessed physical identity")
		}
	}
	filesystem = filesystemMetricFixture()
	if identity, _ := filesystemCapacityIdentity(&model.Worker{ID: "unknown-node"}, filesystem); identity != "" {
		t.Fatal("local filesystem without node identity can be globally aggregated")
	}
}

func TestFilesystemCapacityIdentityVFAT(t *testing.T) {
	filesystem := filesystemMetricFixture()
	filesystem.FilesystemType, filesystem.MountSource = "vfat", "/dev/sda1"
	worker := &model.Worker{ID: "worker-a", NodeUID: "node-a"}
	identity, kind := filesystemCapacityIdentity(worker, filesystem)
	if identity == "" || kind != "node_device" {
		t.Fatalf("vfat identity=%q kind=%q", identity, kind)
	}
	filesystem.Path, filesystem.MountPoint, filesystem.FilesystemId = "/boot/efi", "/boot/efi", "efi"
	alias, _ := filesystemCapacityIdentity(&model.Worker{ID: "worker-b", NodeUID: "node-a"}, filesystem)
	otherNode, _ := filesystemCapacityIdentity(&model.Worker{ID: "worker-c", NodeUID: "node-b"}, filesystem)
	if alias != identity || otherNode == identity {
		t.Fatal("vfat identity does not deduplicate same-node mounts or distinguish nodes")
	}
	if unknownNode, kind := filesystemCapacityIdentity(&model.Worker{ID: "worker-d"}, filesystem); unknownNode != "" || kind != "unresolved" {
		t.Fatal("vfat without node identity received a guessed capacity identity")
	}
	filesystem.MountSource = "unknown-device"
	if unknownDevice, kind := filesystemCapacityIdentity(worker, filesystem); unknownDevice != "" || kind != "unresolved" {
		t.Fatal("vfat without device identity received a guessed capacity identity")
	}
}

func TestFilesystemMetricsIgnorePseudoFilesystems(t *testing.T) {
	for _, scenario := range []string{"mixed", "only_pseudo", "unknown", "invalid", "truncated", "collection_error"} {
		t.Run(scenario, func(t *testing.T) {
			worker := &model.Worker{ID: "worker-a", Region: "region-a", NodeUID: "node-a"}
			pseudo := &agentv1.FilesystemMetrics{
				FilesystemId: "rpc", Path: "/var/lib/nfs/rpc_pipefs", FilesystemType: "rpc_pipefs", MountSource: "sunrpc",
				Status: &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_AVAILABLE},
			}
			filesystem := filesystemMetricFixture()
			sample := &agentv1.ResourceMetrics{Filesystems: []*agentv1.FilesystemMetrics{filesystem, pseudo}}
			switch scenario {
			case "only_pseudo":
				sample.Filesystems = []*agentv1.FilesystemMetrics{pseudo}
			case "unknown":
				filesystem.FilesystemType = "unknown"
			case "invalid":
				filesystem.AvailableBytes = nil
			case "truncated":
				sample.Truncated = true
			case "collection_error":
				sample.CollectionErrors = []*agentv1.CollectionError{{Domain: agentv1.ResourceDomain_RESOURCE_DOMAIN_FILESYSTEM}}
			}
			families, complete, err := gatherFilesystemMetrics(t, worker, sample)
			if err != nil {
				t.Fatal(err)
			}
			if complete != (scenario == "mixed") {
				t.Fatalf("complete=%t scenario=%s", complete, scenario)
			}
			expected := 1
			if scenario == "only_pseudo" {
				expected = 0
			}
			if count := len(families["dataflux_worker_filesystem_available"].GetMetric()); count != expected {
				t.Fatalf("exported filesystem count=%d, want %d", count, expected)
			}
		})
	}
}

func TestFilesystemMetricsCapacityAndMissingValues(t *testing.T) {
	for _, scenario := range []string{"valid", "idle", "missing", "unavailable", "zero", "invalid", "unresolved", "truncated", "collection_error", "duplicate", "empty"} {
		t.Run(scenario, func(t *testing.T) {
			worker := &model.Worker{ID: "worker-a", Region: "region-a", NodeUID: "node-a", IPAddress: "10.0.0.1"}
			filesystem := filesystemMetricFixture()
			sample := &agentv1.ResourceMetrics{Environment: agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER, CgroupMode: agentv1.CgroupMode_CGROUP_MODE_V2, Filesystems: []*agentv1.FilesystemMetrics{filesystem}}
			switch scenario {
			case "idle":
				filesystem.AvailableBytes = proto.Uint64(1000)
			case "missing":
				filesystem.AvailableBytes = nil
			case "unavailable":
				filesystem.Status.State = agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE
			case "zero":
				filesystem.TotalBytes = proto.Uint64(0)
			case "invalid":
				filesystem.AvailableBytes = proto.Uint64(1001)
			case "unresolved":
				worker.NodeUID = ""
			case "truncated":
				sample.Truncated = true
			case "collection_error":
				sample.CollectionErrors = []*agentv1.CollectionError{{Domain: agentv1.ResourceDomain_RESOURCE_DOMAIN_FILESYSTEM}}
			case "duplicate":
				sample.Filesystems = append(sample.Filesystems, proto.Clone(filesystem).(*agentv1.FilesystemMetrics))
			case "empty":
				sample.Filesystems = nil
			}
			families, complete, err := gatherFilesystemMetrics(t, worker, sample)
			if scenario == "duplicate" {
				if err == nil {
					t.Fatal("duplicate filesystem identity accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if complete != (scenario == "valid" || scenario == "idle") {
				t.Fatalf("complete=%v scenario=%s", complete, scenario)
			}
			valid := scenario == "valid" || scenario == "idle" || scenario == "unresolved" || scenario == "truncated" || scenario == "collection_error"
			if !valid {
				if families["dataflux_worker_filesystem_used_bytes"] != nil || families["dataflux_worker_filesystem_capacity_bytes"] != nil {
					t.Fatal("invalid filesystem exported byte values")
				}
				return
			}
			capacityID, kind := filesystemCapacityIdentity(worker, filesystem)
			labels := map[string]string{
				"worker_id": worker.ID, "region": worker.Region, "worker_url": "https://dataflux.example/#/workers/" + worker.ID, "node_uid": worker.NodeUID, "ip_address": worker.IPAddress,
				"resource_environment": "container", "cgroup_mode": "v2", "filesystem_id": filesystem.FilesystemId,
				"path": filesystem.Path, "role": filesystem.Role, "filesystem_type": filesystem.FilesystemType,
				"mount_source": filesystem.MountSource, "mount_point": filesystem.MountPoint, "read_only": "false",
				"capacity_id": capacityID, "capacity_identity": kind,
			}
			requireMetricGauge(t, families, "dataflux_worker_filesystem_available", labels, 1)
			requireMetricGauge(t, families, "dataflux_worker_filesystem_capacity_bytes", labels, 1000)
			requireMetricGauge(t, families, "dataflux_worker_filesystem_available_bytes", labels, float64(filesystem.GetAvailableBytes()))
			requireMetricGauge(t, families, "dataflux_worker_filesystem_used_bytes", labels, float64(1000-filesystem.GetAvailableBytes()))
		})
	}
}

func TestMetricsFilesystemSnapshotReplacement(t *testing.T) {
	metadata := store.NewMemory()
	worker := &model.Worker{ID: "worker-fs", Region: "region-a", NodeUID: "node-a", ConnectionState: "connected"}
	if err := metadata.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	server.ResourceStore = resourceStore.NewStore()
	server.ResourceStore.SetNegotiated(worker.ID, "epoch", true)
	server.ResourceStore.SetConnected(worker.ID, "epoch", true)
	base := time.Now().UTC().Add(-10 * time.Second)
	sample := workerMetricSample(1, base)
	sample.Filesystems = []*agentv1.FilesystemMetrics{filesystemMetricFixture()}
	accept := func() {
		t.Helper()
		accepted, err := server.ResourceStore.Accept(worker.ID, "epoch", sample, time.Now().UTC())
		if err != nil || !accepted {
			t.Fatalf("accept=%t err=%v", accepted, err)
		}
	}
	accept()
	startWorkerMetrics(t, server)
	families := scrapeMetrics(t, server)
	labels := map[string]string{"worker_id": worker.ID, "region": worker.Region, "worker_url": "", "ip_address": ""}
	requireMetricGauge(t, families, "dataflux_worker_filesystem_capacity_complete", labels, 1)
	for name, value := range map[string]float64{"capacity_bytes": 1000, "available_bytes": 600, "used_bytes": 400} {
		family := families["dataflux_worker_filesystem_"+name]
		if len(family.GetMetric()) != 1 || family.GetMetric()[0].GetGauge().GetValue() != value {
			t.Fatalf("filesystem %s: %v", name, family)
		}
	}
	server.StopMetrics()
	sample = proto.Clone(sample).(*agentv1.ResourceMetrics)
	sample.ResourceSequence = 2
	sample.SampledAt = timestamppb.New(base.Add(5 * time.Second))
	sample.Filesystems = nil
	accept()
	startWorkerMetrics(t, server)
	families = scrapeMetrics(t, server)
	requireMetricGauge(t, families, "dataflux_worker_filesystem_capacity_complete", labels, 0)
	for name := range filesystemMetricDescriptions {
		if families["dataflux_worker_"+name] != nil {
			t.Fatalf("removed filesystem retained metric %s", name)
		}
	}
}

func TestMetricsFilesystemCapacityWithLegacyAgentSample(t *testing.T) {
	metadata := store.NewMemory()
	worker := &model.Worker{ID: "worker-legacy-fs", Region: "region-a", NodeUID: "node-a", ConnectionState: "connected"}
	if err := metadata.RegisterWorker(worker); err != nil {
		t.Fatal(err)
	}
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	server.ResourceStore = resourceStore.NewStore()
	server.ResourceStore.SetNegotiated(worker.ID, "epoch", true)
	server.ResourceStore.SetConnected(worker.ID, "epoch", true)
	sample := workerMetricSample(1, time.Now().UTC().Add(-5*time.Second))
	root := filesystemMetricFixture()
	efi := filesystemMetricFixture()
	efi.FilesystemId, efi.Path, efi.MountPoint = "efi", "/boot/efi", "/boot/efi"
	efi.FilesystemType, efi.MountSource = "vfat", "/dev/sda2"
	efi.AvailableBytes = proto.Uint64(900)
	pseudo := filesystemMetricFixture()
	pseudo.FilesystemId, pseudo.Path, pseudo.MountPoint = "rpc", "/var/lib/nfs/rpc_pipefs", "/var/lib/nfs/rpc_pipefs"
	pseudo.FilesystemType, pseudo.MountSource = "rpc_pipefs", "sunrpc"
	pseudo.AvailableBytes = proto.Uint64(0)
	sample.Filesystems = []*agentv1.FilesystemMetrics{root, efi, pseudo}
	original := proto.Clone(sample)
	accepted, err := server.ResourceStore.Accept(worker.ID, "epoch", sample, time.Now().UTC())
	if err != nil || !accepted {
		t.Fatalf("accept=%t err=%v", accepted, err)
	}
	if !proto.Equal(original, sample) {
		t.Fatal("accept mutated the Agent sample")
	}
	view, found := server.ResourceStore.Get(worker.ID, time.Now().UTC())
	if !found || len(view.Latest.GetFilesystems()) != 2 {
		t.Fatalf("stored filesystems=%+v found=%t", view.Latest.GetFilesystems(), found)
	}
	startWorkerMetrics(t, server)
	defer server.StopMetrics()
	families := scrapeMetrics(t, server)
	labels := map[string]string{"worker_id": worker.ID, "region": worker.Region, "worker_url": "", "ip_address": ""}
	requireMetricGauge(t, families, "dataflux_worker_filesystem_capacity_complete", labels, 1)
	requireMetricGauge(t, families, "dataflux_worker_filesystem_max_used_ratio", labels, 0.4)
	requireMetricGauge(t, families, "dataflux_worker_resource_domain_state", map[string]string{
		"worker_id": worker.ID, "region": worker.Region, "worker_url": "", "ip_address": "", "domain": "filesystem", "state": "available",
	}, 1)
	for name := range filesystemMetricDescriptions {
		metrics := families["dataflux_worker_"+name].GetMetric()
		if len(metrics) != 2 {
			t.Fatalf("metric=%s samples=%d, want 2", name, len(metrics))
		}
		for _, metric := range metrics {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "capacity_id" && label.GetValue() == "" {
					t.Fatalf("metric=%s missing capacity identity", name)
				}
			}
		}
	}
}

func TestMetricsFilesystemFailureIsolatedToWorkerDomain(t *testing.T) {
	metadata := store.NewMemory()
	workers := []*model.Worker{
		{ID: "worker-invalid-fs", Region: "region-a", NodeUID: "node-a", ConnectionState: "connected"},
		{ID: "worker-healthy", Region: "region-a", NodeUID: "node-b", ConnectionState: "connected"},
	}
	server := NewServer(metadata, scheduler.New(metadata), nil, nil, nil)
	server.ResourceStore = resourceStore.NewStore()
	for _, worker := range workers {
		if err := metadata.RegisterWorker(worker); err != nil {
			t.Fatal(err)
		}
		server.ResourceStore.SetNegotiated(worker.ID, "epoch", true)
		server.ResourceStore.SetConnected(worker.ID, "epoch", true)
	}
	base := time.Now().UTC().Add(-20 * time.Second)
	accept := func(sequence uint64, invalid bool) {
		t.Helper()
		for _, worker := range workers {
			sample := workerMetricSample(sequence, base.Add(time.Duration(sequence-1)*5*time.Second))
			sample.ServiceCgroup.Memory.WorkingSetBytes = proto.Uint64(sequence * 10)
			sample.Filesystems = []*agentv1.FilesystemMetrics{filesystemMetricFixture()}
			sample.Filesystems[0].AvailableBytes = proto.Uint64(1000 - sequence*250)
			if invalid && worker.ID == workers[0].ID {
				sample.Filesystems = append(sample.Filesystems, proto.Clone(sample.Filesystems[0]).(*agentv1.FilesystemMetrics))
			}
			accepted, err := server.ResourceStore.Accept(worker.ID, "epoch", sample, time.Now().UTC())
			if err != nil || !accepted {
				t.Fatalf("worker=%s accept=%t err=%v", worker.ID, accepted, err)
			}
		}
	}
	accept(1, false)
	accept(2, false)
	for _, phase := range []struct {
		sequence uint64
		invalid  bool
	}{{2, false}, {3, true}, {4, false}} {
		if phase.sequence > 2 {
			accept(phase.sequence, phase.invalid)
		}
		startWorkerMetrics(t, server)
		families := scrapeMetrics(t, server)
		if count := findMetric(families["dataflux_metrics_snapshot_errors_total"], map[string]string{"collector": "worker"}).GetCounter().GetValue(); count != 0 {
			t.Fatalf("filesystem anomaly failed whole snapshot: errors=%g", count)
		}
		for _, worker := range workers {
			labels := map[string]string{"worker_id": worker.ID, "region": worker.Region, "worker_url": "", "ip_address": ""}
			requireMetricGauge(t, families, "dataflux_worker_connected", labels, 1)
			requireMetricGauge(t, families, "dataflux_worker_cpu_usage_cores", labels, .8)
			requireMetricGauge(t, families, "dataflux_worker_memory_usage_bytes", labels, float64(phase.sequence*10))
			requireMetricGauge(t, families, "dataflux_worker_disk_busy_ratio", labels, .4)
			requireMetricGauge(t, families, "dataflux_worker_network_utilization_ratio", labels, .5)
			for _, domain := range []string{"cpu", "memory", "disk", "network"} {
				domainLabels := map[string]string{"worker_id": worker.ID, "region": worker.Region, "worker_url": "", "ip_address": "", "domain": domain, "state": "available"}
				requireMetricGauge(t, families, "dataflux_worker_resource_domain_state", domainLabels, 1)
			}
			invalid := phase.invalid && worker.ID == workers[0].ID
			requireMetricGauge(t, families, "dataflux_worker_filesystem_capacity_complete", labels, metricBool(!invalid))
			expectedState := "available"
			if invalid {
				expectedState = "unavailable"
			}
			for _, state := range []string{"available", "unavailable", "not_applicable"} {
				domainLabels := map[string]string{"worker_id": worker.ID, "region": worker.Region, "worker_url": "", "ip_address": "", "domain": "filesystem", "state": state}
				requireMetricGauge(t, families, "dataflux_worker_resource_domain_state", domainLabels, metricBool(state == expectedState))
			}
			if invalid {
				if findMetric(families["dataflux_worker_filesystem_max_used_ratio"], labels) != nil {
					t.Fatal("invalid filesystem retained aggregate usage")
				}
			} else {
				requireMetricGauge(t, families, "dataflux_worker_filesystem_max_used_ratio", labels, float64(phase.sequence)/4)
			}
			for name := range filesystemMetricDescriptions {
				count := 0
				for _, metric := range families["dataflux_worker_"+name].GetMetric() {
					for _, label := range metric.GetLabel() {
						if label.GetName() == "worker_id" && label.GetValue() == worker.ID {
							count++
							if name == "filesystem_used_bytes" && metric.GetGauge().GetValue() != float64(phase.sequence*250) {
								t.Fatalf("worker=%s retained stale filesystem usage: %v", worker.ID, metric)
							}
						}
					}
				}
				expectedCount := 1
				if invalid {
					expectedCount = 0
				}
				if count != expectedCount {
					t.Fatalf("worker=%s metric=%s invalid=%t samples=%d", worker.ID, name, invalid, count)
				}
			}
		}
		server.StopMetrics()
	}
}
