package main

import (
	"testing"

	"github.com/microyahoo/dataflux/internal/agent/resource"
)

func TestResourcePathConfiguredNormalizesPaths(t *testing.T) {
	paths := []resource.PathSpec{{Path: "/var/lib/dataflux-agent/logs/rclone/rclone.log", Role: "rclone_log"}}
	if !resourcePathConfigured(paths, "/var/lib/dataflux-agent/logs/rclone/../rclone/rclone.log") {
		t.Fatal("expected normalized rclone log path to be recognized")
	}
	if resourcePathConfigured(paths, "") {
		t.Fatal("empty path must not be treated as configured")
	}
}

func TestParseRcloneStatsUsesCoreStatsFields(t *testing.T) {
	info := parseRcloneStats(map[string]any{
		"speed":          float64(12.5),
		"bytes":          float64(4096),
		"transfers":      float64(3),
		"totalTransfers": float64(8),
		"transferring":   []any{map[string]any{"name": "a"}, map[string]any{"name": "b"}},
		"errors":         float64(7),
		"retryError":     true,
		"lastError":      "remote failed",
	})
	if info.GetTransferSpeedBytesPerSecond() != 12.5 || info.GetBytesTransferredTotal() != 4096 {
		t.Fatalf("unexpected speed/bytes: %+v", info)
	}
	if info.GetTransfersCompletedTotal() != 3 || info.GetTransfersInProgress() != 2 || info.GetTransfersPending() != 3 {
		t.Fatalf("unexpected transfer counts: %+v", info)
	}
	if info.GetRetryErrors() != 1 || info.GetLastError() != "remote failed" {
		t.Fatalf("unexpected error fields: %+v", info)
	}
}

func TestParseRcloneStatsSetsZeroValuesWhenCoreStatsIsHealthy(t *testing.T) {
	info := parseRcloneStats(map[string]any{
		"transfers":      float64(4),
		"totalTransfers": float64(4),
		"transferring":   []any{},
		"retryError":     false,
	})
	if info.GetTransfersCompletedTotal() != 4 || info.GetTransfersInProgress() != 0 || info.GetTransfersPending() != 0 || info.GetRetryErrors() != 0 {
		t.Fatalf("unexpected zero values: %+v", info)
	}
	if info.GetLastError() != "" {
		t.Fatalf("unexpected last error: %q", info.GetLastError())
	}
}

func TestParseRcloneStatsOmitsUnknownFields(t *testing.T) {
	info := parseRcloneStats(map[string]any{"inProgress": float64(4), "retryErrors": float64(9), "finalLastError": "old"})
	if info.TransferSpeedBytesPerSecond != nil || info.TransfersInProgress != nil || info.RetryErrors != nil || info.LastError != "" {
		t.Fatalf("parsed unsupported field names: %+v", info)
	}
}
