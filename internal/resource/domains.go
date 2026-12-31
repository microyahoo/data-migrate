package resource

import agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"

func (v View) DomainStates() map[string]string {
	states := map[string]string{}
	for _, domain := range []string{"cpu", "memory", "filesystem", "disk", "network", "pressure"} {
		states[domain] = "unavailable"
		if !v.NegotiatedResourceMetricsV2 {
			states[domain] = "not_applicable"
		}
	}
	if !v.NegotiatedResourceMetricsV2 || v.Latest == nil {
		return states
	}
	scope := v.Latest.GetServiceCgroup()
	if usesHostScope(v.Latest) {
		scope = v.Latest.GetHost()
	}
	set := func(domain string, valid bool, statuses ...*agentv1.CollectionStatus) {
		if valid {
			states[domain] = "available"
			return
		}
		if len(statuses) == 0 {
			return
		}
		for _, status := range statuses {
			if status.GetState() != agentv1.CollectionState_COLLECTION_STATE_NOT_APPLICABLE {
				return
			}
		}
		states[domain] = "not_applicable"
	}
	set("cpu", v.CPUUtilizationRatio != nil, scope.GetCpuStatus())
	set("memory", v.MemoryUtilizationRatio != nil, scope.GetMemoryStatus())
	var disks, networks, filesystems []*agentv1.CollectionStatus
	for _, device := range v.Latest.GetBlockDevices() {
		disks = append(disks, device.GetStatus())
	}
	for _, network := range v.Latest.GetNetworkInterfaces() {
		networks = append(networks, network.GetStatus())
	}
	for _, filesystem := range v.Latest.GetFilesystems() {
		filesystems = append(filesystems, filesystem.GetStatus())
	}
	set("disk", v.DiskBusyRatio != nil, disks...)
	set("network", v.NetworkUtilizationRatio != nil, networks...)
	set("filesystem", v.FilesystemMaxUsedRatio != nil, filesystems...)
	for domain, identity := range map[string]agentv1.ResourceDomain{"disk": agentv1.ResourceDomain_RESOURCE_DOMAIN_BLOCK_DEVICE, "network": agentv1.ResourceDomain_RESOURCE_DOMAIN_NETWORK} {
		count := len(disks)
		if domain == "network" {
			count = len(networks)
		}
		if count != 0 {
			continue
		}
		failed := v.Latest.GetTruncated()
		for _, failure := range v.Latest.GetCollectionErrors() {
			failed = failed || failure.GetDomain() == identity || failure.GetDomain() == agentv1.ResourceDomain_RESOURCE_DOMAIN_UNSPECIFIED
		}
		if !failed {
			states[domain] = "not_applicable"
		}
	}
	if v.PressureState != PressureUnknown && (v.CoverageState == CoverageSufficient || v.CoverageState == CoverageComplete) && states["cpu"] == "available" && states["memory"] == "available" {
		states["pressure"] = "available"
	}
	return states
}
