package agentcontract

import (
	"encoding/binary"
	"hash/fnv"
	"math"
	"math/big"
	"math/bits"
	"math/rand"
)

const (
	// SmartShardSampleByteLimit bounds the sample that must travel inside a
	// command (A/B stat samples and D's second step). C samples and stats on
	// the same Agent, so the limit does not apply there.
	SmartShardSampleByteLimit = 512 << 10
	// SmartShardMinSampleEntries is the smallest truncated sample whose mean
	// is still trusted. Below it planning falls back to the default split.
	SmartShardMinSampleEntries = 64
)

// SmartShardSeed derives the deterministic sampling seed. Inline and uploaded
// manifests use (taskID, ProgressEpoch) so each run replans; remote manifests
// use (taskID, ManifestVersion) so the sample and the split share one version.
func SmartShardSeed(taskID string, revision int64) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(taskID))
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(revision))
	_, _ = h.Write(buf[:])
	return int64(h.Sum64())
}

// PlanFilesPerShard returns files per shard and the resulting shard count:
//
//	filesPerShard = ceil(files × target / bytes)
//	filesPerShard = max(filesPerShard, ceil(files / maxShards))
//	filesPerShard = min(filesPerShard, files)
//
// The multiplication uses big.Int so a large file count cannot overflow.
// Zero means "no plan" (bad input), and the caller keeps its default split.
func PlanFilesPerShard(files int, totalBytes, targetBytes int64, maxShards int) (filesPerShard, shardCount int) {
	if files <= 0 || totalBytes <= 0 || targetBytes <= 0 || maxShards <= 0 {
		return 0, 0
	}
	numerator := new(big.Int).Mul(big.NewInt(int64(files)), big.NewInt(targetBytes))
	numerator.Add(numerator, big.NewInt(totalBytes-1))
	numerator.Div(numerator, big.NewInt(totalBytes))

	perShard := files
	if numerator.IsInt64() && numerator.Int64() < int64(files) {
		perShard = int(numerator.Int64())
	}
	if floor := (files + maxShards - 1) / maxShards; perShard < floor {
		perShard = floor
	}
	if perShard < 1 {
		perShard = 1
	}
	if perShard > files {
		perShard = files
	}
	return perShard, (files + perShard - 1) / perShard
}

// EstimatedTotalBytes extrapolates sampleBytes/sampleEntries to all entries.
// The multiply/divide uses 128 bits so only the final quotient can overflow;
// checking the intermediate product would saturate at MaxInt64/sampleEntries
// (about 4 PiB for K=2048), far below the int64 limit.
func EstimatedTotalBytes(sampleBytes, sampleEntries, totalEntries int64) int64 {
	if sampleBytes <= 0 || sampleEntries <= 0 || totalEntries <= 0 {
		return 0
	}
	divisor := uint64(sampleEntries)
	hi, lo := bits.Mul64(uint64(sampleBytes), uint64(totalEntries))
	if hi >= divisor {
		return math.MaxInt64
	}
	quotient, _ := bits.Div64(hi, lo, divisor)
	if quotient > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(quotient)
}

// CoefficientOfVariation is the population standard deviation divided by the
// mean, counting every sampled entry, readable or not. It is logged so a
// later reader can judge whether the sample size was large enough.
func CoefficientOfVariation(values []int64) float64 {
	if len(values) == 0 {
		return 0
	}
	var sum float64
	for _, v := range values {
		sum += float64(v)
	}
	mean := sum / float64(len(values))
	if mean == 0 {
		return 0
	}
	var squares float64
	for _, v := range values {
		d := float64(v) - mean
		squares += d * d
	}
	return math.Sqrt(squares/float64(len(values))) / mean
}

// Reservoir keeps a uniform sample of the lines it observes without knowing N
// in advance. The seed makes a run reproducible.
type Reservoir struct {
	k     int
	seen  int64
	rnd   *rand.Rand
	items []string
}

func NewReservoir(k int, seed int64) *Reservoir {
	if k < 0 {
		k = 0
	}
	return &Reservoir{k: k, rnd: rand.New(rand.NewSource(seed))}
}

// Add considers one entry. The first k fill the reservoir; afterwards each
// entry replaces a random slot with probability k/seen.
func (r *Reservoir) Add(item string) {
	if r.k == 0 {
		r.seen++
		return
	}
	r.seen++
	if len(r.items) < r.k {
		r.items = append(r.items, item)
		return
	}
	if j := r.rnd.Int63n(r.seen); j < int64(r.k) {
		r.items[j] = item
	}
}

// Items returns the sampled entries. The caller must not retain or mutate it.
func (r *Reservoir) Items() []string { return r.items }

// Seen returns how many entries were observed.
func (r *Reservoir) Seen() int64 { return r.seen }

// ShuffleAndTruncate bounds a sample that must fit in a command. The shuffle
// keeps the retained subset uniform; a sample below SmartShardMinSampleEntries
// after truncation is not trusted and the caller falls back to the default
// split. When the input already fits, it is returned unchanged.
func ShuffleAndTruncate(items []string, limit int, seed int64) []string {
	if limit <= 0 {
		return nil
	}
	total := 0
	for _, item := range items {
		total += len(item)
	}
	if total <= limit {
		return items
	}
	shuffled := append([]string(nil), items...)
	rnd := rand.New(rand.NewSource(seed))
	rnd.Shuffle(len(shuffled), func(i, j int) {
		shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
	})
	used := 0
	for i, item := range shuffled {
		if used+len(item) > limit {
			return shuffled[:i]
		}
		used += len(item)
	}
	return shuffled
}
