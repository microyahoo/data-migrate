package agent

import (
	"testing"

	"github.com/microyahoo/dataflux/internal/agent/rcloneclient"
)

func TestProgressObservationPresence(t *testing.T) {
	missing := progressMessage(&rcloneclient.Progress{Checks: 7})
	if missing.LiveBytesPerSecond != nil || missing.GetCompletedChecks() != 7 || missing.GetSampleId() == "" || !missing.GetSampledAt().IsValid() {
		t.Fatalf("invalid sample: %v", missing)
	}
	zero := progressMessage(&rcloneclient.Progress{SpeedValid: true, ObservationPhase: "verifying"})
	if zero.LiveBytesPerSecond == nil || zero.GetLiveBytesPerSecond() != 0 || zero.GetObservationPhase() != "verifying" || zero.GetSampleId() == missing.GetSampleId() {
		t.Fatalf("invalid zero sample: %v", zero)
	}
}
