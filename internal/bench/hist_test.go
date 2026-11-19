package bench

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// Buckets tile the value range with no gaps, and every value lands in the
// bucket whose range holds it.
func TestBucketsTile(t *testing.T) {
	for b := 0; b < 64*40; b++ {
		if lowest(b+1) <= lowest(b) {
			t.Fatalf("bucket %d starts at %d, bucket %d at %d", b, lowest(b), b+1, lowest(b+1))
		}
	}
	rng := rand.New(rand.NewPCG(1, 1))
	for i := 0; i < 100000; i++ {
		v := uint64(rng.Int64N(1 << uint(rng.IntN(40))))
		b := bucket(v)
		if v < lowest(b) || v >= lowest(b+1) {
			t.Fatalf("value %d in bucket %d [%d, %d)", v, b, lowest(b), lowest(b+1))
		}
		if hi, lo := lowest(b+1), lowest(b); lo >= 64 && float64(hi-lo)/float64(lo) > 1.0/64+1e-9 {
			t.Fatalf("bucket %d is %d wide at %d: more than 1/64", b, hi-lo, lo)
		}
	}
}

// Percentiles agree with the exact ones (sorted samples) within 2%, on
// several distributions including a heavy tail.
func TestQuantilesMatchExact(t *testing.T) {
	rng := rand.New(rand.NewPCG(2, 2))
	dists := map[string]func() time.Duration{
		"uniform 1-10ms":  func() time.Duration { return time.Duration(1000+rng.IntN(9000)) * time.Microsecond },
		"exponential 2ms": func() time.Duration { return time.Duration(rng.ExpFloat64() * 2000 * float64(time.Microsecond)) },
		"lognormal tail": func() time.Duration {
			return time.Duration(math.Exp(rng.NormFloat64()*1.5+7) * float64(time.Microsecond))
		},
		"bimodal 1ms/500ms": func() time.Duration {
			return []time.Duration{time.Millisecond, 500 * time.Millisecond}[rng.IntN(100)/99]
		},
	}
	for name, gen := range dists {
		var h Hist
		var exact []time.Duration
		for i := 0; i < 200000; i++ {
			d := gen().Truncate(time.Microsecond)
			h.Record(d)
			exact = append(exact, d)
		}
		slices.Sort(exact)
		for _, q := range []float64{.5, .9, .95, .99, .999, 1} {
			want := exact[int(math.Ceil(q*float64(len(exact))))-1]
			got := h.Quantile(q)
			if want > 64*time.Microsecond && math.Abs(float64(got-want))/float64(want) > 0.02 {
				t.Fatalf("%s: q%.3f = %v, exact %v", name, q, got, want)
			}
		}
		if h.Max() != exact[len(exact)-1] {
			t.Fatalf("%s: max %v, exact %v", name, h.Max(), exact[len(exact)-1])
		}
	}
}

func TestMerge(t *testing.T) {
	var a, b, all Hist
	for i := 1; i <= 1000; i++ {
		d := time.Duration(i) * time.Millisecond
		all.Record(d)
		if i%2 == 0 {
			a.Record(d)
		} else {
			b.Record(d)
		}
	}
	a.Merge(&b)
	if a.Summary() != all.Summary() {
		t.Fatalf("merged %+v, direct %+v", a.Summary(), all.Summary())
	}
}
