// Package bench is the load generator behind cmd/quorum-bench: closed-
// and open-loop load, a latency histogram, the fsync probe and rig capture
// (EVAL_AND_METRICS sections 5 to 7).
package bench

import (
	"math"
	"math/bits"
	"time"
)

// Hist is a log-linear latency histogram in microseconds: each power of two
// is split into 64 equal sub-buckets, so any recorded value is reported
// within 1/64 (1.6%) of itself. Memory is fixed (about 40 KB), recording is
// O(1), and histograms merge by adding counts. The same idea as
// HdrHistogram, kept to what this project needs.
type Hist struct {
	counts [64 * 64]uint64 // [exponent][sub-bucket]
	n      uint64
	max    uint64
	sum    float64
}

const subBits = 6 // 64 sub-buckets per power of two

func bucket(v uint64) int {
	if v < 1<<subBits {
		return int(v) // exact below 64 us
	}
	e := bits.Len64(v) - 1 // v in [2^e, 2^(e+1))
	shift := e - subBits
	return (shift+1)<<subBits + int(v>>shift) - 1<<subBits
}

// lowest returns the smallest value in bucket b.
func lowest(b int) uint64 {
	if b < 1<<subBits {
		return uint64(b)
	}
	shift := b>>subBits - 1
	sub := uint64(b&(1<<subBits-1)) + 1<<subBits
	return sub << shift
}

// Record adds one latency.
func (h *Hist) Record(d time.Duration) {
	us := uint64(max(d.Microseconds(), 0))
	h.counts[min(bucket(us), len(h.counts)-1)]++
	h.n++
	h.max = max(h.max, us)
	h.sum += float64(us)
}

// Merge adds o's counts to h.
func (h *Hist) Merge(o *Hist) {
	for i, c := range o.counts {
		h.counts[i] += c
	}
	h.n += o.n
	h.max = max(h.max, o.max)
	h.sum += o.sum
}

// Count is the number of values recorded.
func (h *Hist) Count() uint64 { return h.n }

// Max is the largest value recorded, exactly.
func (h *Hist) Max() time.Duration { return time.Duration(h.max) * time.Microsecond }

// Mean is the average.
func (h *Hist) Mean() time.Duration {
	if h.n == 0 {
		return 0
	}
	return time.Duration(h.sum/float64(h.n)) * time.Microsecond
}

// Quantile returns the q-quantile (0 < q <= 1): the middle of the bucket
// holding the ceil(q*n)-th smallest value, capped at the exact maximum.
func (h *Hist) Quantile(q float64) time.Duration {
	if h.n == 0 {
		return 0
	}
	rank := uint64(math.Ceil(q * float64(h.n)))
	rank = max(rank, 1)
	var seen uint64
	for b, c := range h.counts {
		seen += c
		if seen >= rank {
			lo, hi := lowest(b), lowest(b+1)
			mid := lo + (hi-lo)/2
			return time.Duration(min(mid, h.max)) * time.Microsecond
		}
	}
	return h.Max()
}

// Summary is what results files report, in milliseconds.
type Summary struct {
	Count uint64  `json:"count"`
	Mean  float64 `json:"mean_ms"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	P99   float64 `json:"p99_ms"`
	P999  float64 `json:"p999_ms"`
	Max   float64 `json:"max_ms"`
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// Summary returns the usual percentiles.
func (h *Hist) Summary() Summary {
	return Summary{Count: h.n, Mean: ms(h.Mean()), P50: ms(h.Quantile(.5)), P95: ms(h.Quantile(.95)),
		P99: ms(h.Quantile(.99)), P999: ms(h.Quantile(.999)), Max: ms(h.Max())}
}
