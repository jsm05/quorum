package sim

import (
	"math/rand/v2"
	"time"
)

// rand64 adds the two helpers the simulator needs on top of math/rand/v2.
type rand64 struct {
	*rand.Rand
}

// chance returns true with probability p. It always draws a number, even
// when p is 0, so changing a probability never shifts later draws.
func (r *rand64) chance(p float64) bool {
	return r.Float64() < p
}

// between returns a uniform duration in [lo, hi].
func (r *rand64) between(lo, hi time.Duration) time.Duration {
	if hi <= lo {
		return lo
	}
	return lo + time.Duration(r.Int64N(int64(hi-lo)+1))
}
