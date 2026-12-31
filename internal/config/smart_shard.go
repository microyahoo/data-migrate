package config

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Defaults for [scheduler] smart_shard_* settings. See docs/smart-sharding.md.
const (
	DefaultSmartShardMinFiles            = 2
	DefaultSmartShardMaxShards           = 2000
	DefaultSmartShardSampleSize          = 2048
	DefaultSmartShardTargetBytesPerShard = int64(400) << 30 // 400 GiB
	DefaultSmartShardMeasureTimeout      = 60 * time.Second
)

// smartShardSizePattern accepts the 1024-based spellings only: "400GiB",
// "10.24TiB", "512M". "400GB"/"400TB" are rejected instead of being guessed,
// because 1000-vs-1024 silently changes the shard count.
var smartShardSizePattern = regexp.MustCompile(`(?i)^([0-9]+(?:\.[0-9]+)?)([KMGTP]|[KMGTP]iB)$`)

// SmartShardConfig holds the [scheduler] smart_shard_* settings. It is embedded
// in SchedulerConfig so the TOML keys stay at the [scheduler] level.
type SmartShardConfig struct {
	// SmartSharding is the master switch. nil (unset) means on; false turns the
	// feature off for every task, including tasks that opted in.
	SmartSharding *bool `toml:"smart_sharding"`
	// SmartShardMinFiles is the lower file-count bound. Below it the default
	// count-based split is kept.
	SmartShardMinFiles int `toml:"smart_shard_min_files"`
	// SmartShardTargetBytesPerShard is the per-shard capacity target.
	SmartShardTargetBytesPerShard string `toml:"smart_shard_target_bytes_per_shard"`
	// SmartShardMaxShards caps the planned shard count.
	SmartShardMaxShards int `toml:"smart_shard_max_shards"`
	// SmartShardSampleSize is the reservoir size K.
	SmartShardSampleSize int `toml:"smart_shard_sample_size"`
	// SmartShardMeasureTimeout bounds one sampling/measurement attempt,
	// including the planning pass inside SplitManifest.
	SmartShardMeasureTimeout string `toml:"smart_shard_measure_timeout"`
}

// SmartShardSettings is SmartShardConfig with defaults applied and values
// parsed. Call Resolve after loading the file.
type SmartShardSettings struct {
	Enabled             bool
	MinFiles            int
	TargetBytesPerShard int64
	MaxShards           int
	SampleSize          int
	MeasureTimeout      time.Duration
}

// Resolve applies defaults and rejects values that cannot work.
func (c SmartShardConfig) Resolve() (SmartShardSettings, error) {
	settings := SmartShardSettings{
		Enabled:             c.SmartSharding == nil || *c.SmartSharding,
		MinFiles:            c.SmartShardMinFiles,
		TargetBytesPerShard: DefaultSmartShardTargetBytesPerShard,
		MaxShards:           c.SmartShardMaxShards,
		SampleSize:          c.SmartShardSampleSize,
		MeasureTimeout:      DefaultSmartShardMeasureTimeout,
	}
	if settings.MinFiles == 0 {
		settings.MinFiles = DefaultSmartShardMinFiles
	}
	if settings.MinFiles < 0 {
		return SmartShardSettings{}, fmt.Errorf("scheduler.smart_shard_min_files must not be negative")
	}
	if settings.MaxShards == 0 {
		settings.MaxShards = DefaultSmartShardMaxShards
	}
	if settings.MaxShards < 0 {
		return SmartShardSettings{}, fmt.Errorf("scheduler.smart_shard_max_shards must not be negative")
	}
	if settings.SampleSize == 0 {
		settings.SampleSize = DefaultSmartShardSampleSize
	}
	if settings.SampleSize < 0 {
		return SmartShardSettings{}, fmt.Errorf("scheduler.smart_shard_sample_size must not be negative")
	}
	if raw := strings.TrimSpace(c.SmartShardTargetBytesPerShard); raw != "" {
		bytes, err := ParseSmartShardSize(raw)
		if err != nil {
			return SmartShardSettings{}, fmt.Errorf("scheduler.smart_shard_target_bytes_per_shard: %w", err)
		}
		settings.TargetBytesPerShard = bytes
	}
	if raw := strings.TrimSpace(c.SmartShardMeasureTimeout); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return SmartShardSettings{}, fmt.Errorf("scheduler.smart_shard_measure_timeout: %w", err)
		}
		if d <= 0 {
			return SmartShardSettings{}, fmt.Errorf("scheduler.smart_shard_measure_timeout must be positive")
		}
		settings.MeasureTimeout = d
	}
	return settings, nil
}

// Validate is called during startup. It resolves the settings so a bad value
// fails fast instead of silently falling back at scan time.
func (c SmartShardConfig) Validate() error {
	_, err := c.Resolve()
	return err
}

// ParseSmartShardSize parses a 1024-based byte size. Decimal SI suffixes
// ("GB", "TB") are rejected rather than guessed.
func ParseSmartShardSize(raw string) (int64, error) {
	parts := smartShardSizePattern.FindStringSubmatch(strings.TrimSpace(raw))
	if parts == nil {
		return 0, fmt.Errorf("invalid size %q: use K/M/G/T/P or KiB/MiB/GiB/TiB/PiB", raw)
	}
	value, err := strconv.ParseFloat(parts[1], 64)
	if err != nil {
		return 0, fmt.Errorf("invalid size %q: %w", raw, err)
	}
	unit := strings.ToUpper(strings.TrimSuffix(parts[2], "IB"))
	exponent := strings.IndexByte("KMGTPE", unit[0]) + 1
	bytes := value * math.Pow(1024, float64(exponent))
	if math.IsNaN(bytes) || math.IsInf(bytes, 0) || bytes >= math.Exp2(63) || bytes < 1 {
		return 0, fmt.Errorf("size %q is outside the supported byte range", raw)
	}
	return int64(bytes), nil
}
