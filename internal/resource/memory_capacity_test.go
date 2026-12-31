package resource

import (
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"google.golang.org/protobuf/proto"
)

func TestCurrentResourceMemoryCapacityValues(t *testing.T) {
	for _, scenario := range []string{"container", "bare_metal", "finite_service_on_host", "unlimited_container", "missing_working_set", "zero_capacity", "unavailable"} {
		t.Run(scenario, func(t *testing.T) {
			metrics := completeResourceSample(1, time.Now().UTC())
			metrics.Environment = agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_CONTAINER
			metrics.ServiceCgroup.Memory = &agentv1.MemoryMetrics{WorkingSetBytes: proto.Uint64(30), LimitBytes: proto.Uint64(100), LimitKind: agentv1.LimitKind_LIMIT_KIND_FINITE}
			metrics.Host.Memory = &agentv1.MemoryMetrics{CurrentBytes: proto.Uint64(400), TotalBytes: proto.Uint64(1000)}
			wantUsed, wantCapacity := 30.0, 100.0
			switch scenario {
			case "bare_metal":
				metrics.Environment = agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL
				metrics.ServiceCgroup.Memory.LimitKind = agentv1.LimitKind_LIMIT_KIND_UNLIMITED
				wantUsed, wantCapacity = 400, 1000
			case "finite_service_on_host":
				metrics.Environment = agentv1.ResourceEnvironment_RESOURCE_ENVIRONMENT_BARE_METAL
			case "unlimited_container":
				metrics.ServiceCgroup.Memory.LimitKind = agentv1.LimitKind_LIMIT_KIND_UNLIMITED
			case "missing_working_set":
				metrics.ServiceCgroup.Memory.WorkingSetBytes = nil
			case "zero_capacity":
				metrics.ServiceCgroup.Memory.LimitBytes = proto.Uint64(0)
			case "unavailable":
				metrics.ServiceCgroup.MemoryStatus = &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_UNAVAILABLE}
			}
			store := NewStore()
			store.SetNegotiated("worker-1", "epoch", true)
			view := acceptResourceView(t, store, "epoch", metrics)
			if scenario == "unlimited_container" || scenario == "missing_working_set" || scenario == "zero_capacity" || scenario == "unavailable" {
				if view.MemoryUsageBytes != nil || view.MemoryCapacityBytes != nil || view.MemoryUtilizationRatio != nil {
					t.Fatalf("unknown memory exported used=%v capacity=%v ratio=%v", view.MemoryUsageBytes, view.MemoryCapacityBytes, view.MemoryUtilizationRatio)
				}
				return
			}
			requireResourceValue(t, "memory_usage_bytes", view.MemoryUsageBytes, wantUsed)
			requireResourceValue(t, "memory_capacity_bytes", view.MemoryCapacityBytes, wantCapacity)
			requireResourceValue(t, "memory_ratio", view.MemoryUtilizationRatio, wantUsed/wantCapacity)
		})
	}
}
