package api

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"github.com/microyahoo/dataflux/internal/model"
	resourceStore "github.com/microyahoo/dataflux/internal/resource"
	filesysteminfo "github.com/microyahoo/dataflux/internal/resource/filesystem"
	"github.com/prometheus/client_golang/prometheus"
)

var filesystemMetricLabels = []string{
	"worker_id", "region", "worker_url", "node_uid", "ip_address", "resource_environment", "cgroup_mode",
	"filesystem_id", "path", "role", "filesystem_type", "mount_source", "mount_point", "read_only", "capacity_id", "capacity_identity",
}

var filesystemMetricDescriptions = map[string]string{
	"filesystem_available":       "Whether the reported filesystem has valid total and available byte values; identity may still be unresolved.",
	"filesystem_capacity_bytes":  "Reported filesystem total bytes; deduplicate confirmed capacity_id values before aggregating across workers.",
	"filesystem_available_bytes": "Reported filesystem bytes available to an unprivileged process.",
	"filesystem_used_bytes":      "Filesystem capacity minus available bytes, including reserved blocks unavailable to an unprivileged process.",
}

func filesystemCapacityIdentity(worker *model.Worker, filesystem *agentv1.FilesystemMetrics) (string, string) {
	kind, filesystemType := "", strings.ToLower(filesystem.GetFilesystemType())
	source := strings.TrimSpace(filesystem.GetMountSource())
	var identity []string
	switch {
	case (filesystemType == "nfs" || filesystemType == "nfs4" || filesystemType == "cifs" || filesystemType == "smb3") && source != "":
		kind = "shared_source"
		if filesystemType == "nfs4" {
			filesystemType = "nfs"
		}
		if filesystemType == "smb3" {
			filesystemType = "cifs"
		}
		identity = []string{kind, filesystemType, source}
	case worker.NodeUID != "" && strings.HasPrefix(source, "/dev/") &&
		(filesystemType == "ext2" || filesystemType == "ext3" || filesystemType == "ext4" || filesystemType == "xfs" || filesystemType == "btrfs" || filesystemType == "vfat"):
		kind = "node_device"
		identity = []string{kind, worker.NodeUID, filesystemType, source}
	default:
		return "", "unresolved"
	}
	encoded, _ := json.Marshal(identity)
	return fmt.Sprintf("%x", sha256.Sum256(encoded)), kind
}

func collectFilesystemMetrics(worker *model.Worker, view resourceStore.View, descriptors map[string]*prometheus.Desc, workerURL string) ([]prometheus.Metric, bool, error) {
	if view.Latest == nil {
		return nil, false, nil
	}
	sample := view.Latest
	complete := len(sample.GetFilesystems()) > 0 && !sample.GetTruncated()
	for _, failure := range sample.GetCollectionErrors() {
		if failure.GetDomain() == agentv1.ResourceDomain_RESOURCE_DOMAIN_FILESYSTEM || failure.GetDomain() == agentv1.ResourceDomain_RESOURCE_DOMAIN_UNSPECIFIED {
			complete = false
		}
	}
	var metrics []prometheus.Metric
	seen := map[string]bool{}
	for _, filesystem := range sample.GetFilesystems() {
		if filesysteminfo.IsPseudoType(filesystem.GetFilesystemType()) {
			continue
		}
		identity := filesystem.GetFilesystemId()
		if seen[identity] {
			return nil, false, fmt.Errorf("worker %s has duplicate filesystem identity %q", worker.ID, identity)
		}
		seen[identity] = true
		capacityID, capacityIdentity := filesystemCapacityIdentity(worker, filesystem)
		labels := []string{
			worker.ID, worker.Region, workerURL, worker.NodeUID, worker.IPAddress,
			strings.ToLower(strings.TrimPrefix(sample.GetEnvironment().String(), "RESOURCE_ENVIRONMENT_")),
			strings.ToLower(strings.TrimPrefix(sample.GetCgroupMode().String(), "CGROUP_MODE_")),
			identity, filesystem.GetPath(), filesystem.GetRole(), filesystem.GetFilesystemType(), filesystem.GetMountSource(),
			filesystem.GetMountPoint(), strconv.FormatBool(filesystem.GetReadOnly()), capacityID, capacityIdentity,
		}
		emit := func(name string, value float64) {
			metrics = append(metrics, prometheus.MustNewConstMetric(descriptors[name], prometheus.GaugeValue, value, labels...))
		}
		valid := filesystem.GetStatus().GetState() == agentv1.CollectionState_COLLECTION_STATE_AVAILABLE &&
			filesystem.TotalBytes != nil && filesystem.AvailableBytes != nil && filesystem.GetTotalBytes() > 0 && filesystem.GetAvailableBytes() <= filesystem.GetTotalBytes()
		emit("filesystem_available", metricBool(valid))
		complete = complete && valid && capacityID != "" && identity != ""
		if valid {
			emit("filesystem_capacity_bytes", float64(filesystem.GetTotalBytes()))
			emit("filesystem_available_bytes", float64(filesystem.GetAvailableBytes()))
			emit("filesystem_used_bytes", float64(filesystem.GetTotalBytes()-filesystem.GetAvailableBytes()))
		}
	}
	return metrics, complete && len(seen) > 0, nil
}
