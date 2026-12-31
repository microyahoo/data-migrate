package model

import (
	"math"
	"slices"
	"testing"
	"time"
)

// The store implementations and their SQL must agree on which statuses are
// live (may still be doing work) and active (may have Agent-side work to
// stop). Deriving both from one list is what keeps a rescan from deleting
// shards that are still in flight.
func TestShardStatusSets(t *testing.T) {
	live := []ShardStatus{
		ShardStatusPending, ShardStatusAssigned, ShardStatusDispatched,
		ShardStatusRunning, ShardStatusUnknown,
	}
	if got := LiveShardStatuses(); !slices.Equal(got, live) {
		t.Fatalf("LiveShardStatuses = %v, want %v", got, live)
	}
	active := []ShardStatus{
		ShardStatusAssigned, ShardStatusDispatched, ShardStatusRunning, ShardStatusUnknown,
	}
	if got := ActiveShardStatuses(); !slices.Equal(got, active) {
		t.Fatalf("ActiveShardStatuses = %v, want %v", got, active)
	}
	if got := ShardStatusStrings(active); !slices.Equal(got, []string{"assigned", "dispatched", "running", "unknown"}) {
		t.Fatalf("ShardStatusStrings = %v", got)
	}
	if got := ShardStatusSQLList(active); got != "'assigned','dispatched','running','unknown'" {
		t.Fatalf("ShardStatusSQLList = %q", got)
	}
	for _, status := range live {
		if !status.IsLive() {
			t.Errorf("%s: IsLive = false, want true", status)
		}
	}
	for _, status := range active {
		if !status.IsActive() {
			t.Errorf("%s: IsActive = false, want true", status)
		}
	}
	if ShardStatusPending.IsActive() {
		t.Error("pending: IsActive = true, want false (no Agent work to stop)")
	}
	for _, status := range []ShardStatus{
		ShardStatusSucceeded, ShardStatusFailed, ShardStatusCanceled, ShardStatusInterrupted,
	} {
		if status.IsLive() || status.IsActive() {
			t.Errorf("%s: terminal status reported live or active", status)
		}
	}
}

func TestShardRetryDelay(t *testing.T) {
	for _, tc := range []struct {
		retry int
		want  time.Duration
	}{
		{1, 30 * time.Second},
		{3, 2 * time.Minute},
		{7, 32 * time.Minute},
		{8, time.Hour},
		{math.MaxInt, time.Hour},
	} {
		if got := ShardRetryDelay(tc.retry); got != tc.want {
			t.Errorf("retry %d: got %s, want %s", tc.retry, got, tc.want)
		}
	}
}
