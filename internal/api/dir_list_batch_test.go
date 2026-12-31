package api

import (
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestDirListBatchSize(t *testing.T) {
	cases := []struct {
		name      string
		task      *model.Task
		dirCount  int
		maxShards int
		want      int
	}{
		{name: "below cap keeps one dir per shard", task: &model.Task{}, dirCount: 500, maxShards: 1000, want: 1},
		{name: "at cap keeps one dir per shard", task: &model.Task{}, dirCount: 1000, maxShards: 1000, want: 1},
		{name: "just over cap batches by two", task: &model.Task{}, dirCount: 1001, maxShards: 1000, want: 2},
		{name: "far over cap batches by ceil", task: &model.Task{}, dirCount: 3_000_000, maxShards: 1000, want: 3000},
		{name: "not evenly divisible rounds up", task: &model.Task{}, dirCount: 2001, maxShards: 1000, want: 3},
		{name: "zero maxShards falls back to default 200", task: &model.Task{}, dirCount: 2001, maxShards: 0, want: 11},
		{name: "default cap keeps small scans single-dir", task: &model.Task{}, dirCount: 200, maxShards: 0, want: 1},
		{name: "explicit DirsPerShard wins over cap", task: &model.Task{DirsPerShard: 50}, dirCount: 3_000_000, maxShards: 1000, want: 50},
		{name: "explicit DirsPerShard of 1 respected", task: &model.Task{DirsPerShard: 1}, dirCount: 3_000_000, maxShards: 1000, want: 1},
		{name: "insight forces one dir per shard", task: &model.Task{TaskType: model.TaskTypeInsight}, dirCount: 3_000_000, maxShards: 1000, want: 1},
		{name: "insight forces one dir per shard even with explicit DirsPerShard", task: &model.Task{TaskType: model.TaskTypeInsight, DirsPerShard: 10}, dirCount: 3_000_000, maxShards: 1000, want: 1},
		{name: "custom cap honored", task: &model.Task{}, dirCount: 5000, maxShards: 100, want: 50},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := dirListBatchSize(tc.task, tc.dirCount, tc.maxShards); got != tc.want {
				t.Fatalf("dirListBatchSize(dirCount=%d, maxShards=%d) = %d, want %d",
					tc.dirCount, tc.maxShards, got, tc.want)
			}
		})
	}
}

// TestDirListBatchSizeCapsShardCount asserts the invariant the cap exists for:
// the resulting shard count never exceeds maxShards, for a range of inputs.
func TestDirListBatchSizeCapsShardCount(t *testing.T) {
	const maxShards = 1000
	for _, dirCount := range []int{1, 999, 1000, 1001, 12345, 999_999, 3_000_000} {
		batch := dirListBatchSize(&model.Task{}, dirCount, maxShards)
		shards := (dirCount + batch - 1) / batch
		if shards > maxShards {
			t.Errorf("dirCount=%d batch=%d yields %d shards, exceeds cap %d", dirCount, batch, shards, maxShards)
		}
	}
}

func TestDirBatchPrefix(t *testing.T) {
	cases := []struct {
		name  string
		batch []string
		want  string
	}{
		{
			name:  "single directory shown verbatim",
			batch: []string{"/a/b/c/97872024"},
			want:  "/a/b/c/97872024",
		},
		{
			name: "batch collapses leaf and counts actual dirs",
			batch: []string{
				"/sharedfs-a1/share/trajcaching_v3/perception_state_optimizer_120W_backfill_0902/97872024",
				"/sharedfs-a1/share/trajcaching_v3/perception_state_optimizer_120W_backfill_0902/97872025",
				"/sharedfs-a1/share/trajcaching_v3/perception_state_optimizer_120W_backfill_0902/97872026",
			},
			want: "/sharedfs-a1/share/trajcaching_v3/perception_state_optimizer_120W_backfill_0902/{...} (+3)",
		},
		{
			name:  "relative single-segment parent",
			batch: []string{"alpha", "beta"},
			want:  "{...} (+2)",
		},
		{
			name:  "top-level absolute dirs",
			batch: []string{"/alpha", "/beta", "/gamma"},
			want:  "/{...} (+3)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := dirBatchPrefix(tc.batch); got != tc.want {
				t.Fatalf("dirBatchPrefix(%v) = %q, want %q", tc.batch, got, tc.want)
			}
		})
	}
}
