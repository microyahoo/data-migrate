package resource

import (
	"testing"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
)

func TestResourceDomainStates(t *testing.T) {
	view := View{}
	for domain, state := range view.DomainStates() {
		if state != "not_applicable" {
			t.Fatalf("unsupported %s=%s", domain, state)
		}
	}
	view.NegotiatedResourceMetricsV2 = true
	for domain, state := range view.DomainStates() {
		if state != "unavailable" {
			t.Fatalf("missing %s=%s", domain, state)
		}
	}
	store := NewStore()
	base := time.Unix(1000, 0)
	store.SetNegotiated("worker-1", "epoch", true)
	view = acceptResourceView(t, store, "epoch", completeResourceSample(1, base))
	if view.DomainStates()["cpu"] != "unavailable" || view.DomainStates()["memory"] != "available" {
		t.Fatal(view.DomainStates())
	}
	view = acceptResourceView(t, store, "epoch", completeResourceSample(2, base.Add(5*time.Second)))
	for _, domain := range []string{"cpu", "memory", "disk", "network", "filesystem"} {
		if view.DomainStates()[domain] != "available" {
			t.Fatal(view.DomainStates())
		}
	}
	sample := completeResourceSample(3, base.Add(10*time.Second))
	sample.NetworkInterfaces[0].LinkSpeedBitsPerSecond = nil
	view = acceptResourceView(t, store, "epoch", sample)
	if view.DomainStates()["network"] != "unavailable" {
		t.Fatal("missing denominator masquerades as available")
	}
	sample = completeResourceSample(4, base.Add(15*time.Second))
	sample.BlockDevices[0].Status = &agentv1.CollectionStatus{State: agentv1.CollectionState_COLLECTION_STATE_NOT_APPLICABLE}
	view = acceptResourceView(t, store, "epoch", sample)
	if view.DomainStates()["disk"] != "not_applicable" {
		t.Fatal(view.DomainStates())
	}
	view.Latest.BlockDevices = nil
	view.DiskBusyRatio = nil
	view.Latest.CollectionErrors = nil
	view.Latest.Truncated = false
	if view.DomainStates()["disk"] != "not_applicable" {
		t.Fatal("no applicable devices must be explicit")
	}
	view.Latest.CollectionErrors = []*agentv1.CollectionError{{Domain: agentv1.ResourceDomain_RESOURCE_DOMAIN_BLOCK_DEVICE}}
	if view.DomainStates()["disk"] != "unavailable" {
		t.Fatal("collection error hidden as not applicable")
	}
}
