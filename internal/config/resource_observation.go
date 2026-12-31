package config

import (
	"fmt"
	"time"

	resourceStore "github.com/microyahoo/dataflux/internal/resource"
)

// ResourceObservationConfig is deliberately observation-only. It controls
// retention, freshness and pressure reporting; it has no scheduler knobs.
// Thresholds are nested to match the public [resources.thresholds] TOML
// contract.
type ResourceObservationConfig struct {
	Window                     string                  `toml:"window"`
	AgingAfter                 string                  `toml:"aging_after"`
	StaleAfter                 string                  `toml:"stale_after"`
	Retention                  string                  `toml:"retention"`
	MinSupportedSampleInterval string                  `toml:"min_supported_sample_interval"`
	MaxSupportedSampleInterval string                  `toml:"max_supported_sample_interval"`
	MaxSamplesPerWorker        int                     `toml:"max_samples_per_worker"`
	Thresholds                 ResourceThresholdConfig `toml:"thresholds"`
}

type ResourceThresholdConfig struct {
	CPUUtilizationLow                float64 `toml:"cpu_utilization_low"`
	CPUUtilizationHigh               float64 `toml:"cpu_utilization_high"`
	CPUUtilizationCritical           float64 `toml:"cpu_utilization_critical"`
	CPUThrottledLow                  float64 `toml:"cpu_throttled_low"`
	CPUThrottledHigh                 float64 `toml:"cpu_throttled_high"`
	CPUThrottledCritical             float64 `toml:"cpu_throttled_critical"`
	MemoryUtilizationLow             float64 `toml:"service_memory_low"`
	MemoryUtilizationHigh            float64 `toml:"service_memory_high"`
	MemoryUtilizationCritical        float64 `toml:"service_memory_critical"`
	HostMemoryUtilizationLow         float64 `toml:"host_memory_low"`
	HostMemoryUtilizationHigh        float64 `toml:"host_memory_high"`
	HostMemoryUtilizationCritical    float64 `toml:"host_memory_critical"`
	DiskBusyLow                      float64 `toml:"disk_busy_low"`
	DiskBusyHigh                     float64 `toml:"disk_busy_high"`
	DiskBusyCritical                 float64 `toml:"disk_busy_critical"`
	NetworkUtilizationLow            float64 `toml:"network_utilization_low"`
	NetworkUtilizationHigh           float64 `toml:"network_utilization_high"`
	NetworkUtilizationCritical       float64 `toml:"network_utilization_critical"`
	FilesystemUsedLow                float64 `toml:"filesystem_used_low"`
	FilesystemUsedHigh               float64 `toml:"filesystem_used_high"`
	FilesystemUsedCritical           float64 `toml:"filesystem_used_critical"`
	FilesystemAvailableCriticalBytes uint64  `toml:"filesystem_available_critical_bytes"`
	HighConfirmSamples               int     `toml:"high_confirm_samples"`
	CriticalConfirmSamples           int     `toml:"critical_confirm_samples"`
	RecoveryConfirmSamples           int     `toml:"recovery_confirm_samples"`
}

func (c ResourceObservationConfig) StoreConfig() (resourceStore.Config, error) {
	result := resourceStore.DefaultConfig()
	parse := func(name, raw string, destination *time.Duration) error {
		if raw == "" {
			return nil
		}
		parsed, err := time.ParseDuration(raw)
		if err != nil {
			return fmt.Errorf("parse %s: %w", name, err)
		}
		*destination = parsed
		return nil
	}
	for _, item := range []struct {
		name string
		raw  string
		to   *time.Duration
	}{
		{"resources.window", c.Window, &result.Window},
		{"resources.aging_after", c.AgingAfter, &result.AgingAfter},
		{"resources.stale_after", c.StaleAfter, &result.StaleAfter},
		{"resources.retention", c.Retention, &result.Retention},
		{"resources.min_supported_sample_interval", c.MinSupportedSampleInterval, &result.MinSupportedSampleInterval},
		{"resources.max_supported_sample_interval", c.MaxSupportedSampleInterval, &result.MaxSupportedSampleInterval},
	} {
		if err := parse(item.name, item.raw, item.to); err != nil {
			return resourceStore.Config{}, err
		}
	}
	if c.MaxSamplesPerWorker > 0 {
		result.MaxSamplesPerWorker = c.MaxSamplesPerWorker
	}
	t := c.Thresholds
	if t.CPUUtilizationLow != 0 {
		result.CPUUtilizationLow = t.CPUUtilizationLow
	}
	if t.CPUUtilizationHigh != 0 {
		result.CPUUtilizationHigh = t.CPUUtilizationHigh
	}
	if t.CPUUtilizationCritical != 0 {
		result.CPUUtilizationCritical = t.CPUUtilizationCritical
	}
	if t.CPUThrottledLow != 0 {
		result.CPUThrottledLow = t.CPUThrottledLow
	}
	if t.CPUThrottledHigh != 0 {
		result.CPUThrottledHigh = t.CPUThrottledHigh
	}
	if t.CPUThrottledCritical != 0 {
		result.CPUThrottledCritical = t.CPUThrottledCritical
	}
	if t.MemoryUtilizationLow != 0 {
		result.MemoryUtilizationLow = t.MemoryUtilizationLow
	}
	if t.MemoryUtilizationHigh != 0 {
		result.MemoryUtilizationHigh = t.MemoryUtilizationHigh
	}
	if t.MemoryUtilizationCritical != 0 {
		result.MemoryUtilizationCritical = t.MemoryUtilizationCritical
	}
	if t.HostMemoryUtilizationLow != 0 {
		result.HostMemoryUtilizationLow = t.HostMemoryUtilizationLow
	}
	if t.HostMemoryUtilizationHigh != 0 {
		result.HostMemoryUtilizationHigh = t.HostMemoryUtilizationHigh
	}
	if t.HostMemoryUtilizationCritical != 0 {
		result.HostMemoryUtilizationCritical = t.HostMemoryUtilizationCritical
	}
	if t.DiskBusyLow != 0 {
		result.DiskBusyLow = t.DiskBusyLow
	}
	if t.DiskBusyHigh != 0 {
		result.DiskBusyHigh = t.DiskBusyHigh
	}
	if t.DiskBusyCritical != 0 {
		result.DiskBusyCritical = t.DiskBusyCritical
	}
	if t.NetworkUtilizationLow != 0 {
		result.NetworkUtilizationLow = t.NetworkUtilizationLow
	}
	if t.NetworkUtilizationHigh != 0 {
		result.NetworkUtilizationHigh = t.NetworkUtilizationHigh
	}
	if t.NetworkUtilizationCritical != 0 {
		result.NetworkUtilizationCritical = t.NetworkUtilizationCritical
	}
	if t.FilesystemUsedLow != 0 {
		result.FilesystemUsedLow = t.FilesystemUsedLow
	}
	if t.FilesystemUsedHigh != 0 {
		result.FilesystemUsedHigh = t.FilesystemUsedHigh
	}
	if t.FilesystemUsedCritical != 0 {
		result.FilesystemUsedCritical = t.FilesystemUsedCritical
	}
	if t.FilesystemAvailableCriticalBytes != 0 {
		result.FilesystemAvailableCriticalBytes = t.FilesystemAvailableCriticalBytes
	}
	if t.HighConfirmSamples != 0 {
		result.HighConfirmSamples = t.HighConfirmSamples
	}
	if t.CriticalConfirmSamples != 0 {
		result.CriticalConfirmSamples = t.CriticalConfirmSamples
	}
	if t.RecoveryConfirmSamples != 0 {
		result.RecoveryConfirmSamples = t.RecoveryConfirmSamples
	}
	if err := result.Validate(); err != nil {
		return resourceStore.Config{}, err
	}
	return result, nil
}
