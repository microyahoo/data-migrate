package config

import (
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
)

func TestSmartShardDefaults(t *testing.T) {
	var cfg Config
	settings, err := cfg.Scheduler.SmartShardConfig.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	if !settings.Enabled {
		t.Fatal("feature should default to enabled")
	}
	if settings.MinFiles != DefaultSmartShardMinFiles ||
		settings.MaxShards != DefaultSmartShardMaxShards ||
		settings.SampleSize != DefaultSmartShardSampleSize ||
		settings.TargetBytesPerShard != DefaultSmartShardTargetBytesPerShard ||
		settings.MeasureTimeout != DefaultSmartShardMeasureTimeout {
		t.Fatalf("defaults = %+v", settings)
	}
}

func TestSmartShardTOMLKeys(t *testing.T) {
	var cfg Config
	const doc = `
[scheduler]
smart_sharding = false
smart_shard_min_files = 5
smart_shard_target_bytes_per_shard = "10.24TiB"
smart_shard_max_shards = 100
smart_shard_sample_size = 512
smart_shard_measure_timeout = "90s"
`
	if _, err := toml.Decode(doc, &cfg); err != nil {
		t.Fatal(err)
	}
	settings, err := cfg.Scheduler.SmartShardConfig.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	if settings.Enabled {
		t.Fatal("smart_sharding=false should disable the feature")
	}
	if settings.MinFiles != 5 || settings.MaxShards != 100 || settings.SampleSize != 512 {
		t.Fatalf("settings = %+v", settings)
	}
	tib := int64(1) << 40
	if want := int64(10.24 * float64(tib)); settings.TargetBytesPerShard != want {
		t.Fatalf("target = %d, want %d", settings.TargetBytesPerShard, want)
	}
	if settings.MeasureTimeout != 90*time.Second {
		t.Fatalf("timeout = %s", settings.MeasureTimeout)
	}
}

func TestParseSmartShardSize(t *testing.T) {
	tib := int64(1) << 40
	for _, tc := range []struct {
		in      string
		want    int64
		wantErr bool
	}{
		{in: "400GiB", want: 400 << 30},
		{in: "512M", want: 512 << 20},
		{in: "10.24TiB", want: int64(10.24 * float64(tib))},
		{in: "400GB", wantErr: true},
		{in: "1TB", wantErr: true},
		{in: "1EiB", wantErr: true},
		{in: "0", wantErr: true},
		{in: "-1GiB", wantErr: true},
	} {
		got, err := ParseSmartShardSize(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("ParseSmartShardSize(%q) = %d, want error", tc.in, got)
			}
			continue
		}
		if err != nil {
			t.Fatalf("ParseSmartShardSize(%q) = %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("ParseSmartShardSize(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestSmartShardRejectsInvalidValues(t *testing.T) {
	for _, tc := range []SmartShardConfig{
		{SmartShardMinFiles: -1},
		{SmartShardMaxShards: -1},
		{SmartShardSampleSize: -1},
		{SmartShardTargetBytesPerShard: "400GB"},
		{SmartShardMeasureTimeout: "0s"},
		{SmartShardMeasureTimeout: "soon"},
	} {
		if _, err := tc.Resolve(); err == nil {
			t.Fatalf("Resolve(%+v) succeeded, want error", tc)
		} else if !strings.Contains(err.Error(), "scheduler.smart_shard") {
			t.Fatalf("error %q does not name the setting", err)
		}
	}
}
