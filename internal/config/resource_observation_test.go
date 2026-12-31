package config

import (
	"testing"
	"time"
)

func TestResourceObservationConfigUsesObservationOnlyDefaults(t *testing.T) {
	storeConfig, err := (ResourceObservationConfig{}).StoreConfig()
	if err != nil {
		t.Fatal(err)
	}
	if storeConfig.Window != time.Minute || storeConfig.Retention != 90*time.Second || storeConfig.MaxSamplesPerWorker != 47 {
		t.Fatalf("unexpected defaults: %+v", storeConfig)
	}
}

func TestResourceObservationConfigParsesDurationsAndRejectsInvalidRanges(t *testing.T) {
	valid := ResourceObservationConfig{
		Window: "30s", AgingAfter: "45s", StaleAfter: "2m", Retention: "60s",
		MinSupportedSampleInterval: "2s", MaxSupportedSampleInterval: "10s", MaxSamplesPerWorker: 32,
		Thresholds: ResourceThresholdConfig{HighConfirmSamples: 2, CriticalConfirmSamples: 1, RecoveryConfirmSamples: 3},
	}
	storeConfig, err := valid.StoreConfig()
	if err != nil {
		t.Fatal(err)
	}
	if storeConfig.Window != 30*time.Second || storeConfig.AgingAfter != 45*time.Second || storeConfig.StaleAfter != 2*time.Minute {
		t.Fatalf("durations were not applied: %+v", storeConfig)
	}
	invalid := valid
	invalid.StaleAfter = "20s"
	if _, err := invalid.StoreConfig(); err == nil {
		t.Fatal("expected stale-after validation error")
	}
}
