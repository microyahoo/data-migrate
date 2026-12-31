package api

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/observability"
	resourceStore "github.com/microyahoo/dataflux/internal/resource"
	"github.com/microyahoo/dataflux/internal/store"
)

func (s *Server) MetricsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	return mux
}

var workerMetricDescriptions = map[string]string{
	"connected":                     "Whether the Worker Agent stream is connected.",
	"scheduling_state":              "Current Worker administrative scheduling state.",
	"resource_protocol_supported":   "Whether resource metrics v2 was negotiated on the current Agent connection.",
	"resource_sample_age_seconds":   "Age of the latest received resource sample at snapshot collection time.",
	"resource_sample_state":         "Current resource sample freshness state.",
	"resource_sequence_gap":         "Number of resource sequence slots not observed by Server in the current agent epoch.",
	"resource_availability_state":   "Current resource sample availability state.",
	"resource_coverage_state":       "Current resource observation window coverage state.",
	"resource_pressure_state":       "Current resource pressure state.",
	"resource_domain_state":         "Whether a resource domain is computable, unavailable or explicitly not applicable.",
	"cpu_utilization_ratio":         "Effective CPU utilization ratio.",
	"cpu_usage_cores":               "Effective CPU usage in cores.",
	"cpu_capacity_cores":            "Effective CPU capacity in cores.",
	"memory_utilization_ratio":      "Effective memory utilization ratio.",
	"memory_usage_bytes":            "Effective used memory in bytes, using service working set with a finite limit or bare-metal host used memory.",
	"memory_capacity_bytes":         "Effective memory capacity in bytes, paired with memory_usage_bytes; omitted when capacity is unknown or unlimited.",
	"filesystem_capacity_complete":  "Whether every reported filesystem has valid capacity and a resolvable deduplication identity, with no truncated filesystem observations.",
	"host_memory_utilization_ratio": "Host memory utilization ratio.",
	"disk_busy_ratio":               "Maximum observed block device busy ratio.",
	"network_utilization_ratio":     "Maximum observed network interface utilization ratio.",
	"filesystem_max_used_ratio":     "Maximum observed filesystem used-space ratio.",
	"host_load1":                    "Host load average over one minute.",

	"service_memory_current_bytes":     "Worker service cgroup memory usage including charged file cache.",
	"service_memory_working_set_bytes": "Worker service cgroup working set, including when no finite limit is configured.",
	"service_memory_current_ratio":     "Worker service cgroup current usage divided by its finite memory limit.",
	"service_memory_cache_bytes":       "Worker service cgroup file cache (memory.stat cache on v1 or file on v2).",
	"host_memory_cache_bytes":          "Host Cached bytes from /proc/meminfo.",
	"rclone_resident_memory_bytes":     "Resident memory of the rclone process in bytes.",
}

var workerMetricStates = map[string][]string{
	"scheduling_state":            {"enabled", "disabled"},
	"resource_sample_state":       {"missing", "fresh", "aging", "stale"},
	"resource_availability_state": {"complete", "partial", "unavailable"},
	"resource_coverage_state":     {"insufficient", "partial", "sufficient", "complete"},
	"resource_pressure_state":     {"unknown", "normal", "high", "critical", "recovering"},
}

func (s *Server) initMetrics(rdb *redis.Client) {
	descriptors := make(map[string]*prometheus.Desc, len(workerMetricDescriptions))
	descriptorList := make([]*prometheus.Desc, 0, len(workerMetricDescriptions))
	for name, help := range workerMetricDescriptions {
		labels := []string{"worker_id", "region", "worker_url", "ip_address"}
		if _, state := workerMetricStates[name]; state {
			labels = append(labels, "state")
		}
		if name == "resource_domain_state" {
			labels = append(labels, "domain", "state")
		}
		descriptors[name] = prometheus.NewDesc("dataflux_worker_"+name, help, labels, nil)
		descriptorList = append(descriptorList, descriptors[name])
	}
	for name, definition := range deviceMetricDefinitions {
		labels := append([]string{"worker_id", "region", "worker_url", "node_uid", "ip_address", "resource_environment", "cgroup_mode"}, definition.identity)
		if definition.directional {
			labels = append(labels, "direction")
		}
		descriptors[name] = prometheus.NewDesc("dataflux_worker_"+name, definition.help, labels, nil)
		descriptorList = append(descriptorList, descriptors[name])
	}
	for name, help := range filesystemMetricDescriptions {
		descriptors[name] = prometheus.NewDesc("dataflux_worker_"+name, help, filesystemMetricLabels, nil)
		descriptorList = append(descriptorList, descriptors[name])
	}
	dependencies := make(map[string]observability.DependencyCheck)
	if database, ok := s.Store.(interface{ Ping(context.Context) error }); ok {
		dependencies["postgres"] = database.Ping
	}
	if rdb != nil {
		dependencies["redis"] = func(ctx context.Context) error { return rdb.Ping(ctx).Err() }
	}
	s.metrics = observability.New(func(ctx context.Context) ([]prometheus.Metric, error) {
		return s.collectWorkerMetrics(ctx, descriptors)
	}, descriptorList, dependencies, &s.taskQueryMetrics)
	s.RegisterMetrics(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "dataflux_sse_subscriptions",
		Help: "Active SSE subscriptions on this server, excluding authorization probes and pending requests.",
	}, func() float64 { return float64(s.Hub.subscriberCount()) }))
	if source, ok := s.Store.(interface {
		DatabaseMetrics() *observability.DatabaseMetrics
	}); ok && source.DatabaseMetrics() != nil {
		s.RegisterMetrics(source.DatabaseMetrics())
	}
}

func (s *Server) RegisterMetrics(collectors ...prometheus.Collector) {
	s.metrics.Register(collectors...)
}

// SetMetricsPublicURL stores the normalized base URL used to build worker_url
// metric labels. It is independent of business metrics so worker labels do not
// depend on the business collector switch. An empty raw URL clears the value.
func (s *Server) SetMetricsPublicURL(raw string) error {
	if raw == "" {
		s.metricsPublicURL = ""
		return nil
	}
	normalized, err := observability.NormalizePublicURL(raw)
	if err != nil {
		return err
	}
	s.metricsPublicURL = normalized
	return nil
}

func (s *Server) workerMetricURL(workerID string) string {
	if s.metricsPublicURL == "" {
		return ""
	}
	return observability.WorkerMetricURL(s.metricsPublicURL, workerID)
}

func (s *Server) InstrumentHTTP(mux *http.ServeMux, next http.Handler) http.Handler {
	return s.metrics.InstrumentHTTP(mux, next)
}

func (s *Server) StartMetrics(ctx context.Context, workerEnabled bool) {
	s.metrics.Start(ctx, workerEnabled)
}

func (s *Server) StopMetrics() {
	if s.inventoryMetrics != nil {
		s.inventoryMetrics.Stop()
	}
	if s.businessMetrics != nil {
		s.businessMetrics.Stop()
	}
	s.metrics.Stop()
}

func (s *Server) ConfigureBusinessMetrics(publicURL string, maxAge time.Duration) error {
	if maxAge < 30*time.Second {
		return fmt.Errorf("business transfer speed max age must be at least 30s")
	}
	if _, ok := s.Store.(interface {
		ObserveBusiness(context.Context, store.SchedulerLease, func(*store.BusinessObservationTx) error) error
	}); !ok {
		return fmt.Errorf("business observation requires a transactional PostgreSQL store")
	}
	if _, ok := s.Store.(interface {
		ObserveTaskInventory(context.Context, store.SchedulerLease, func(*store.BusinessObservationTx) error) error
	}); !ok {
		return fmt.Errorf("task inventory requires an independent PostgreSQL reader")
	}
	normalized, err := observability.NormalizePublicURL(publicURL)
	if err != nil {
		return err
	}
	if s.businessMetrics != nil {
		return fmt.Errorf("business metrics already configured")
	}
	s.businessCollector = newBusinessCollector(s, normalized, maxAge)
	descriptors := []*prometheus.Desc{s.businessCollector.duration}
	var inventoryDescriptors []*prometheus.Desc
	for name, descriptor := range s.businessCollector.descriptors {
		if name == "dataflux_tasks" || name == "dataflux_tasks_by_owner" || name == "dataflux_task_inventory_transferred_bytes" {
			inventoryDescriptors = append(inventoryDescriptors, descriptor)
		} else {
			descriptors = append(descriptors, descriptor)
		}
	}
	s.businessMetrics = observability.NewBusinessExporter(descriptors)
	s.metrics.RegisterBusiness(s.businessMetrics)
	s.inventoryMetrics = observability.NewTaskInventoryExporter(inventoryDescriptors)
	s.metrics.RegisterInventory(s.inventoryMetrics)
	return nil
}

func (s *Server) StartBusinessMetrics(ctx context.Context, lease store.SchedulerLease) {
	if projector, ok := s.Store.(interface {
		ProjectObservations(context.Context, store.SchedulerLease) (store.ObservationPipelineStatus, error)
	}); ok {
		s.metrics.StartProjection(ctx, func(ctx context.Context) (observability.ProjectionStatus, error) {
			status, err := projector.ProjectObservations(ctx, lease)
			result := observability.ProjectionStatus{Pending: float64(status.Pending), Quarantined: float64(status.Quarantined), OldestSeconds: status.OldestSeconds, Processed: status.Processed}
			if status.LastSuccess != nil {
				result.LastSuccess = float64(status.LastSuccess.UnixNano()) / 1e9
			}
			return result, err
		}, store.IsObservationProjectorBusy)
	}
	if s.businessMetrics != nil {
		s.businessMetrics.Start(ctx, func(ctx context.Context) (observability.BusinessSnapshot, error) {
			return s.businessCollector.collect(ctx, lease)
		})
	}
	if s.inventoryMetrics != nil {
		s.inventoryMetrics.Start(ctx, func(ctx context.Context) (observability.BusinessSnapshot, error) {
			return s.businessCollector.collectInventory(ctx, lease)
		})
	}
	if cleaner, ok := s.Store.(interface {
		CleanupObservations(context.Context, store.SchedulerLease) (float64, error)
	}); ok {
		s.metrics.StartCleanup(ctx, func(ctx context.Context) (float64, error) { return cleaner.CleanupObservations(ctx, lease) })
	}
}

func (s *Server) collectWorkerMetrics(ctx context.Context, descriptors map[string]*prometheus.Desc) ([]prometheus.Metric, error) {
	reader, ok := s.Store.(store.WorkerObservationReader)
	if !ok {
		return nil, fmt.Errorf("worker store does not support context-aware observation")
	}
	workers, err := reader.ListWorkersContext(ctx)
	if err != nil {
		return nil, logging.WithErrorStage("list_workers", err)
	}
	metrics := make([]prometheus.Metric, 0, len(workers)*32)
	now := time.Now().UTC()
	for _, worker := range workers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if worker == nil {
			return nil, logging.WithErrorStage("validate_worker", fmt.Errorf("worker observation returned a nil worker"))
		}
		gauge := func(name string, value float64, extra ...string) {
			labels := append([]string{worker.ID, worker.Region, s.workerMetricURL(worker.ID), worker.IPAddress}, extra...)
			metrics = append(metrics, prometheus.MustNewConstMetric(descriptors[name], prometheus.GaugeValue, value, labels...))
		}
		state := func(name, current string) {
			for _, candidate := range workerMetricStates[name] {
				gauge(name, metricBool(candidate == current), candidate)
			}
		}
		view, found := resourceStore.View{}, false
		if s.ResourceStore != nil {
			view, found = s.ResourceStore.Get(worker.ID, now)
		}
		connected := worker.ConnectionState == "connected"
		if found {
			connected = view.Connected
		} else {
			view.SampleState, view.AvailabilityState = resourceStore.SampleMissing, resourceStore.AvailabilityUnavailable
			view.CoverageState, view.PressureState = resourceStore.CoverageInsufficient, resourceStore.PressureUnknown
		}
		filesystemMetrics, complete, filesystemErr := collectFilesystemMetrics(worker, view, descriptors, s.workerMetricURL(worker.ID))
		domainStates := view.DomainStates()
		if filesystemErr != nil {
			domainStates["filesystem"] = "unavailable"
			view.FilesystemMaxUsedRatio, view.FilesystemMinAvailableBytes = nil, nil
			filesystemMetrics, complete = nil, false
		}
		gauge("connected", metricBool(connected))
		scheduling := "enabled"
		if worker.SchedulingState == "disabled" || worker.SchedulingDisabled {
			scheduling = "disabled"
		}
		state("scheduling_state", scheduling)
		gauge("resource_protocol_supported", metricBool(found && connected && view.NegotiatedResourceMetricsV2))
		if found && view.Latest != nil {
			gauge("resource_sample_age_seconds", max(0, now.Sub(view.ReceivedAt).Seconds()))
			gauge("resource_sequence_gap", float64(view.ResourceSequenceGap))
		}
		state("resource_sample_state", string(view.SampleState))
		state("resource_availability_state", string(view.AvailabilityState))
		state("resource_coverage_state", string(view.CoverageState))
		state("resource_pressure_state", string(view.PressureState))
		for domain, current := range domainStates {
			for _, candidate := range []string{"available", "unavailable", "not_applicable"} {
				gauge("resource_domain_state", metricBool(candidate == current), domain, candidate)
			}
		}
		for name, value := range map[string]*float64{
			"cpu_utilization_ratio":         view.CPUUtilizationRatio,
			"cpu_usage_cores":               view.CPUUsageCores,
			"cpu_capacity_cores":            view.CPUCapacityCores,
			"memory_utilization_ratio":      view.MemoryUtilizationRatio,
			"memory_usage_bytes":            view.MemoryUsageBytes,
			"memory_capacity_bytes":         view.MemoryCapacityBytes,
			"host_memory_utilization_ratio": view.HostMemoryUtilizationRatio,
			"disk_busy_ratio":               view.DiskBusyRatio,
			"network_utilization_ratio":     view.NetworkUtilizationRatio,
			"filesystem_max_used_ratio":     view.FilesystemMaxUsedRatio,
			"host_load1":                    view.HostLoad1,
		} {
			if value != nil {
				gauge(name, *value)
			}
		}
		collectWorkerMemory(view.Latest, gauge)
		deviceMetrics, err := collectDeviceMetrics(worker, view, descriptors, s.workerMetricURL(worker.ID))
		if err != nil {
			return nil, logging.WithErrorStage("device_metrics", err)
		}
		metrics = append(metrics, deviceMetrics...)
		gauge("filesystem_capacity_complete", metricBool(complete))
		metrics = append(metrics, filesystemMetrics...)
	}
	return metrics, ctx.Err()
}

// These scopes are independent. In particular a bare-metal Worker may have
// an unlimited service cgroup and still report both service and host samples.
func collectWorkerMemory(sample *agentv1.ResourceMetrics, gauge func(string, float64, ...string)) {
	bytes := func(name string, value *uint64) {
		if value != nil {
			gauge(name, float64(*value))
		}
	}
	const available = agentv1.CollectionState_COLLECTION_STATE_AVAILABLE
	service := sample.GetServiceCgroup()
	if m := service.GetMemory(); service.GetMemoryStatus().GetState() == available && m != nil {
		bytes("service_memory_current_bytes", m.CurrentBytes)
		bytes("service_memory_working_set_bytes", m.WorkingSetBytes)
		bytes("service_memory_cache_bytes", m.CacheBytes)
		if m.CurrentBytes != nil && m.GetLimitKind() == agentv1.LimitKind_LIMIT_KIND_FINITE && m.GetLimitBytes() > 0 {
			gauge("service_memory_current_ratio", float64(*m.CurrentBytes)/float64(m.GetLimitBytes()))
		}
	}
	host := sample.GetHost()
	if m := host.GetMemory(); host.GetMemoryStatus().GetState() == available && m != nil {
		bytes("host_memory_cache_bytes", m.CacheBytes)
	}
	rclone := sample.GetRcloneProcess()
	if process := rclone.GetProcess(); rclone.GetProcessStatus().GetState() == available && process != nil {
		bytes("rclone_resident_memory_bytes", process.ResidentMemoryBytes)
	}
}

func metricBool(value bool) float64 {
	if value {
		return 1
	}
	return 0
}
