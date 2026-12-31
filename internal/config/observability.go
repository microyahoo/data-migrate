package config

import (
	"fmt"
	"time"
)

type ObservabilityConfig struct {
	WorkerEnabled       bool   `toml:"worker_enabled"`
	BusinessEnabled     bool   `toml:"business_enabled"`
	TransferSpeedMaxAge string `toml:"transfer_speed_max_age"`
}

func (c ObservabilityConfig) Validate() error {
	if _, err := c.SpeedMaxAge(); err != nil {
		return err
	}
	return nil
}

func (c ObservabilityConfig) SpeedMaxAge() (time.Duration, error) {
	if c.TransferSpeedMaxAge == "" {
		return 30 * time.Second, nil
	}
	value, err := time.ParseDuration(c.TransferSpeedMaxAge)
	if err != nil || value < 30*time.Second {
		return 0, fmt.Errorf("observability.transfer_speed_max_age must be a duration of at least 30s")
	}
	return value, nil
}
