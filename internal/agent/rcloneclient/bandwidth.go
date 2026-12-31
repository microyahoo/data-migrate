package rcloneclient

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var bandwidthSizePattern = regexp.MustCompile(`(?i)^(\+?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:e[+-]?[0-9]+)?)([kmgtpe](?:i[b]?)?|b)?$`)

func bandwidthBytes(value string) (int64, error) {
	if strings.EqualFold(value, "off") {
		return 0, nil
	}
	parts := bandwidthSizePattern.FindStringSubmatch(value)
	if parts == nil {
		return 0, fmt.Errorf("invalid bandwidth %q", value)
	}
	number, err := strconv.ParseFloat(parts[1], 64)
	if err != nil {
		return 0, fmt.Errorf("invalid bandwidth %q: %w", value, err)
	}
	suffix := strings.ToLower(parts[2])
	multiplier := float64(1024)
	if suffix == "b" {
		multiplier = 1
	} else if suffix != "" {
		multiplier = math.Pow(1024, float64(strings.IndexByte("kmgtpe", suffix[0])+1))
	}
	bytes := number * multiplier
	if math.IsNaN(bytes) || math.IsInf(bytes, 0) || bytes >= math.Exp2(63) || (number > 0 && bytes < 1) {
		return 0, fmt.Errorf("bandwidth %q is outside the supported byte range", value)
	}
	return int64(bytes), nil
}

func ValidateBandwidthLimit(value string) error {
	_, err := jobBandwidthConfig(JobConfig{BWLimit: value})
	return err
}

func validateBandwidthTimeSlot(value string) error {
	clock := value
	if weekday, remainder, found := strings.Cut(value, "-"); found {
		switch strings.ToLower(weekday) {
		case "sun", "sunday", "mon", "monday", "tue", "tuesday", "wed", "wednesday", "thu", "thursday", "fri", "friday", "sat", "saturday":
		default:
			return fmt.Errorf("invalid bandwidth weekday %q", weekday)
		}
		clock = remainder
	}
	if len(clock) != 5 {
		return fmt.Errorf("invalid bandwidth time %q: expected HH:MM", clock)
	}
	if _, err := time.Parse("15:04", clock); err != nil {
		return fmt.Errorf("invalid bandwidth time %q: %w", clock, err)
	}
	return nil
}

func jobBandwidthConfig(cfg JobConfig) (map[string]any, error) {
	config := map[string]any{}
	if cfg.BWLimit == "" {
		return config, nil
	}
	transfers := cfg.Transfers
	if transfers <= 0 {
		transfers = 4
	}
	if cfg.KnownFiles && cfg.FilesFromRaw == "" && len(cfg.Files) > 0 && len(cfg.Dirs) == 0 && len(cfg.Files) < transfers {
		transfers = len(cfg.Files)
	}
	tokens := strings.FieldsFunc(cfg.BWLimit, func(character rune) bool { return character == ' ' || character == ';' })
	if len(tokens) == 0 {
		return nil, fmt.Errorf("empty bandwidth limit")
	}
	values := make([]int64, len(tokens))
	prefixes := make([]string, len(tokens))
	timetable := len(tokens) > 1 || strings.Contains(cfg.BWLimit, ",")
	for index, token := range tokens {
		rate := token
		if timetable {
			if strings.Count(token, ",") != 1 {
				return nil, fmt.Errorf("invalid bandwidth time slot %q: expected [weekday-]HH:MM,rate", token)
			}
			prefix, limit, _ := strings.Cut(token, ",")
			if err := validateBandwidthTimeSlot(prefix); err != nil {
				return nil, err
			}
			prefixes[index], rate = prefix+",", limit
		}
		if strings.Contains(rate, ":") {
			return nil, fmt.Errorf("directional bandwidth limits are not supported: %q; use a single rate", rate)
		}
		bytes, err := bandwidthBytes(rate)
		if err != nil {
			return nil, err
		}
		if bytes > 0 && bytes < int64(transfers) {
			transfers = int(bytes)
		}
		values[index] = bytes
	}
	for index, bytes := range values {
		rate := "off"
		if bytes > 0 {
			rate = strconv.FormatInt(bytes/int64(transfers), 10) + "B"
		}
		tokens[index] = prefixes[index] + rate
	}
	config["BwLimitFile"] = strings.Join(tokens, " ")
	config["Transfers"] = transfers
	return config, nil
}
