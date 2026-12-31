package rcloneclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestJobBandwidthConfig(t *testing.T) {
	for _, test := range []struct {
		name      string
		config    JobConfig
		wantLimit string
		transfers int
	}{
		{"unlimited", JobConfig{}, "", 0},
		{"default parallelism", JobConfig{BWLimit: "1M"}, "262144B", 4},
		{"explicit parallelism", JobConfig{BWLimit: "1GiB", Transfers: 8}, "134217728B", 8},
		{"decimal", JobConfig{BWLimit: "1.5Mi", Transfers: 3}, "524288B", 3},
		{"no suffix means KiB", JobConfig{BWLimit: "8", Transfers: 4}, "2048B", 4},
		{"tiny positive limit", JobConfig{BWLimit: "2B", Transfers: 4}, "1B", 2},
		{"single known file", JobConfig{BWLimit: "1M", Transfers: 4, Files: []string{"a"}, KnownFiles: true}, "1048576B", 1},
		{"unknown file can be directory", JobConfig{BWLimit: "1M", Transfers: 4, Files: []string{"a"}}, "262144B", 4},
		{"manifest must not reduce concurrency", JobConfig{BWLimit: "1M", Transfers: 4, Files: []string{"a"}, KnownFiles: true, FilesFromRaw: "/tmp/manifest"}, "262144B", 4},
		{"off", JobConfig{BWLimit: "off", Transfers: 2}, "off", 2},
		{"zero", JobConfig{BWLimit: "0", Transfers: 2}, "off", 2},
		{"time slots", JobConfig{BWLimit: "08:00,1M 18:00,off", Transfers: 4}, "08:00,262144B 18:00,off", 4},
		{"weekday slots", JobConfig{BWLimit: "Mon-08:00,2M;Tue-18:00,off", Transfers: 4}, "Mon-08:00,524288B Tue-18:00,off", 4},
		{"full weekday names", JobConfig{BWLimit: "Monday-08:00,1M Friday-18:00,off", Transfers: 4}, "Monday-08:00,262144B Friday-18:00,off", 4},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := ValidateBandwidthLimit(test.config.BWLimit); err != nil {
				t.Fatalf("server validation rejected valid limit: %v", err)
			}
			got, err := jobBandwidthConfig(test.config)
			if err != nil {
				t.Fatal(err)
			}
			if _, exists := got["BwLimit"]; exists {
				t.Fatal("ineffective process-wide BwLimit must not be sent")
			}
			if test.wantLimit == "" {
				if len(got) != 0 {
					t.Fatalf("unexpected unlimited config: %v", got)
				}
				return
			}
			if got["BwLimitFile"] != test.wantLimit || got["Transfers"] != test.transfers {
				t.Fatalf("config=%v, want per-file limit=%q transfers=%d", got, test.wantLimit, test.transfers)
			}
		})
	}
}

func TestJobBandwidthConfigRejectsInvalidLimits(t *testing.T) {
	for _, limit := range []string{
		" ", "nonsense", "1 MB", "-1M", "1M:2M:3M", "NaN", "Inf", "1e99B", "0.1B", "10MB",
		"1M 2M", "08:00,1M 2M", "25:00,1M", "08:60,1M", "8:00,1M", "08-00,1M",
		"Funday-08:00,1M", "Mon-08:00-extra,1M", "08:00,,1M", ",1M", "08:00,", "08:00,abc",
	} {
		t.Run(limit, func(t *testing.T) {
			if err := ValidateBandwidthLimit(limit); err == nil {
				t.Fatalf("server validation accepted invalid limit %q", limit)
			}
			if _, err := jobBandwidthConfig(JobConfig{BWLimit: limit}); err == nil {
				t.Fatalf("accepted invalid limit %q", limit)
			}
		})
	}
}

func TestAsyncTransfersUseJobLocalBandwidth(t *testing.T) {
	for _, operation := range []string{"copy", "move"} {
		t.Run(operation, func(t *testing.T) {
			calls := 0
			srv := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				calls++
				if request.URL.Path != "/sync/"+operation {
					t.Errorf("unexpected endpoint %s", request.URL.Path)
				}
				var body struct {
					Config map[string]any `json:"_config"`
				}
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				if body.Config["BwLimitFile"] != "524288B" || body.Config["Transfers"] != float64(2) {
					t.Errorf("unexpected bandwidth config %v", body.Config)
				}
				json.NewEncoder(writer).Encode(map[string]any{"jobid": 7})
			}))
			defer srv.Close()
			client := New(srv.URL, "", "")
			start := client.AsyncCopy
			if operation == "move" {
				start = client.AsyncMove
			}
			if _, err := start(context.Background(), "/source", "/destination", "", "limited", JobConfig{BWLimit: "1M", Transfers: 2}); err != nil {
				t.Fatal(err)
			}
			if calls != 1 {
				t.Fatalf("calls=%d, must not change global bandwidth", calls)
			}
			for _, limit := range []string{"invalid", "1M:2M", "off:1M", "1M:off", "off:off", "0:1M", "08:00,1M:2M", "08:00,1M 18:00,off:1M", "Mon-08:00,off;Tue-18:00,1M:off"} {
				if _, err := start(context.Background(), "/source", "/destination", "", "invalid", JobConfig{BWLimit: limit}); err == nil || calls != 1 {
					t.Fatalf("invalid limit %q reached rclone: calls=%d err=%v", limit, calls, err)
				}
			}
		})
	}
}

func TestBandwidthLimitRejectsDirectionalRates(t *testing.T) {
	for _, limit := range []string{
		"1M:2M", "off:1M", "1M:off", "off:off", "0:1M", "1M:0", "0:0", ":1M", "1M:",
		"08:00,1M:2M", "08:00,1M 18:00,off:1M", "Mon-08:00,off;Tue-18:00,1M:off",
	} {
		t.Run(limit, func(t *testing.T) {
			if err := ValidateBandwidthLimit(limit); err == nil || !strings.Contains(err.Error(), "directional bandwidth limits are not supported") {
				t.Fatalf("validation error=%v, want unsupported directional bandwidth error", err)
			}
			if config, err := jobBandwidthConfig(JobConfig{BWLimit: limit}); err == nil || config != nil {
				t.Fatalf("config=%v err=%v, want rejection without rclone config", config, err)
			}
		})
	}
}
