package agentcontract

import (
	"fmt"
	"math"
	"testing"
)

func TestPlanFilesPerShard(t *testing.T) {
	const (
		gib = int64(1) << 30
		tib = 1024 * gib
		pib = 1024 * tib
	)
	for _, tc := range []struct {
		name       string
		files      int
		total      int64
		wantPer    int
		wantShards int
	}{
		// The table in docs/smart-sharding.md.
		{name: "target wins", files: 5000, total: 100 * tib, wantPer: 20, wantShards: 250},
		{name: "target wins large list", files: 52000, total: 20 * tib, wantPer: 1016, wantShards: 52},
		{name: "max shards wins", files: 5000, total: 1 * pib, wantPer: 3, wantShards: 1667},
		{name: "max shards wins large list", files: 52000, total: 1 * pib, wantPer: 26, wantShards: 2000},
		{name: "single shard", files: 1000, total: 300 * gib, wantPer: 1000, wantShards: 1},
		{name: "exact target", files: 100, total: 100 * 400 * gib, wantPer: 1, wantShards: 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			per, shards := PlanFilesPerShard(tc.files, tc.total, 400*gib, 2000)
			if per != tc.wantPer || shards != tc.wantShards {
				t.Fatalf("PlanFilesPerShard = %d/%d, want %d/%d", per, shards, tc.wantPer, tc.wantShards)
			}
		})
	}
	if per, shards := PlanFilesPerShard(0, 1, 1, 1); per != 0 || shards != 0 {
		t.Fatalf("bad input = %d/%d, want 0/0", per, shards)
	}
	if per, shards := PlanFilesPerShard(10, 0, 1, 1); per != 0 || shards != 0 {
		t.Fatalf("zero bytes = %d/%d, want 0/0", per, shards)
	}
}

// 100k-1M files with a similar size are the distribution the mean-based plan
// handles best: every shard gets the same file count and roughly the same
// bytes, and N only matters through the max-shards floor.
func TestPlanSimilarSizeLists(t *testing.T) {
	const (
		mib = int64(1) << 20
		gib = int64(1) << 30
	)
	for _, tc := range []struct {
		name       string
		files      int
		mean       int64
		wantPer    int
		wantShards int
	}{
		// Total below one target shard: the formula returns one shard, which the
		// Server turns into the default-split fallback.
		{"100k-1MiB-below-target", 100_000, 1 * mib, 100_000, 1},
		{"100k-10MiB", 100_000, 10 * mib, 40_960, 3},
		{"100k-100MiB", 100_000, 100 * mib, 4_096, 25},
		{"100k-1GiB", 100_000, 1 * gib, 400, 250},
		{"100k-4GiB", 100_000, 4 * gib, 100, 1_000},
		// 500k.
		{"500k-1MiB", 500_000, 1 * mib, 409_600, 2},
		{"500k-10MiB", 500_000, 10 * mib, 40_960, 13},
		{"500k-100MiB", 500_000, 100 * mib, 4_096, 123},
		{"500k-1GiB", 500_000, 1 * gib, 400, 1_250},
		{"500k-4GiB-max-shards", 500_000, 4 * gib, 250, 2_000},
		// 1M.
		{"1M-1MiB", 1_000_000, 1 * mib, 409_600, 3},
		{"1M-10MiB", 1_000_000, 10 * mib, 40_960, 25},
		{"1M-100MiB", 1_000_000, 100 * mib, 4_096, 245},
		{"1M-1GiB-max-shards", 1_000_000, 1 * gib, 500, 2_000},
		{"1M-4GiB-max-shards", 1_000_000, 4 * gib, 500, 2_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			total := int64(tc.files) * tc.mean
			per, shards := PlanFilesPerShard(tc.files, total, 400*gib, 2000)
			if per != tc.wantPer || shards != tc.wantShards {
				t.Fatalf("PlanFilesPerShard(%d, %d) = %d/%d, want %d/%d",
					tc.files, total, per, shards, tc.wantPer, tc.wantShards)
			}
		})
	}
}

func TestReservoirIsDeterministicAndBounded(t *testing.T) {
	const seed = 42
	a := NewReservoir(10, seed)
	b := NewReservoir(10, seed)
	for i := 0; i < 1000; i++ {
		item := fmt.Sprintf("file-%d", i)
		a.Add(item)
		b.Add(item)
	}
	if a.Seen() != 1000 {
		t.Fatalf("seen = %d, want 1000", a.Seen())
	}
	if len(a.Items()) != 10 {
		t.Fatalf("sample = %d, want 10", len(a.Items()))
	}
	for i := range a.Items() {
		if a.Items()[i] != b.Items()[i] {
			t.Fatalf("same seed diverged at %d: %q vs %q", i, a.Items()[i], b.Items()[i])
		}
	}
	// A different revision must replan.
	c := NewReservoir(10, seed+1)
	for i := 0; i < 1000; i++ {
		c.Add(fmt.Sprintf("file-%d", i))
	}
	same := true
	for i := range a.Items() {
		if a.Items()[i] != c.Items()[i] {
			same = false
			break
		}
	}
	if same {
		t.Fatal("different seeds produced the same sample")
	}
}

func TestSmartShardSeedDependsOnTaskAndRevision(t *testing.T) {
	base := SmartShardSeed("task-a", 1)
	if base == SmartShardSeed("task-b", 1) {
		t.Fatal("task id does not affect the seed")
	}
	if base == SmartShardSeed("task-a", 2) {
		t.Fatal("revision does not affect the seed")
	}
	if base != SmartShardSeed("task-a", 1) {
		t.Fatal("seed is not deterministic")
	}
}

func TestEstimatedTotalBytesStaysExactAndClamps(t *testing.T) {
	const gib = int64(1) << 30
	// 1024 sampled entries of 1 GiB each, extrapolated to 1M entries: ~1 PiB.
	if got, want := EstimatedTotalBytes(1024*gib, 1024, 1_000_000), int64(1_000_000)*gib; got != want {
		t.Fatalf("EstimatedTotalBytes = %d, want %d", got, want)
	}
	// The intermediate product exceeds MaxInt64 (2048 × 200 GiB × 50,000),
	// but the quotient (~9.8 PiB) does not. It must not saturate.
	const mean = 200 * gib
	const k = 2048
	got := EstimatedTotalBytes(mean*k, k, 50_000)
	want := int64(50_000) * mean
	if got != want {
		t.Fatalf("large extrapolation = %d, want %d (saturated too early?)", got, want)
	}
	// Only a quotient that itself exceeds MaxInt64 saturates.
	if got := EstimatedTotalBytes(math.MaxInt64/2, 1, 10); got != math.MaxInt64 {
		t.Fatalf("EstimatedTotalBytes overflow = %d, want MaxInt64", got)
	}
	if got := EstimatedTotalBytes(0, 1, 10); got != 0 {
		t.Fatalf("empty sample = %d, want 0", got)
	}
}

func TestEstimatedTotalBytesLargePlanUsesExactTotal(t *testing.T) {
	const (
		gib = int64(1) << 30
		tib = 1024 * gib
	)
	// N=50,000, mean=200 GiB: B≈9.77 PiB. With T=10TiB the exact plan is
	// ceil(10 TiB / 200 GiB) = 52 files/shard and 962 shards; the saturated
	// total produced 25/2000.
	total := EstimatedTotalBytes(200*gib*2048, 2048, 50_000)
	per, shards := PlanFilesPerShard(50_000, total, 10*tib, 2000)
	if per != 52 || shards != 962 {
		t.Fatalf("plan = %d/%d, want 52/962", per, shards)
	}
}

func TestCoefficientOfVariation(t *testing.T) {
	if got := CoefficientOfVariation([]int64{100, 100, 100}); got != 0 {
		t.Fatalf("cv = %v, want 0", got)
	}
	if got := CoefficientOfVariation(nil); got != 0 {
		t.Fatalf("empty cv = %v, want 0", got)
	}
	// Population stddev of {1,3} is 1, mean 2, so cv = 0.5.
	if got := CoefficientOfVariation([]int64{1, 3}); math.Abs(got-0.5) > 1e-9 {
		t.Fatalf("cv = %v, want 0.5", got)
	}
}

func TestShuffleAndTruncate(t *testing.T) {
	items := []string{"aaaa", "bbbb", "cccc", "dddd"}
	if got := ShuffleAndTruncate(items, 16, 1); len(got) != 4 {
		t.Fatalf("fits: %d items, want 4", len(got))
	}
	got := ShuffleAndTruncate(items, 8, 1)
	if len(got) != 2 {
		t.Fatalf("truncated = %d items, want 2", len(got))
	}
	same := ShuffleAndTruncate(items, 8, 1)
	for i := range got {
		if got[i] != same[i] {
			t.Fatalf("same seed diverged at %d", i)
		}
	}
}
