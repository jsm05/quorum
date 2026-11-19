package bench

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// Op performs one operation for worker w. It returns an error only for
// failures (unknown outcomes, unavailability); a failed condition is an
// answer, not an error.
type Op func(ctx context.Context, w int) error

// ClosedResult is a closed-loop run's outcome.
type ClosedResult struct {
	Sessions   int     `json:"sessions"`
	Ops        uint64  `json:"ops"`
	Errors     uint64  `json:"errors"`
	Throughput float64 `json:"ops_per_s"`
	ErrorRate  float64 `json:"error_rate"`
	Latency    Summary `json:"latency"`
}

// ClosedLoop runs sessions workers, each sending its next request when the
// previous one returns, for warmup then measure, and counts what finished
// inside the measured window. Its latency hides queueing (a slow server
// slows the load too); use OpenLoop for latency.
func ClosedLoop(ctx context.Context, sessions int, warmup, measure time.Duration, op Op) ClosedResult {
	start := time.Now()
	from, to := start.Add(warmup), start.Add(warmup+measure)
	var mu sync.Mutex
	var total Hist
	var ops, errs atomic.Uint64
	var wg sync.WaitGroup
	for w := 0; w < sessions; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			var h Hist
			for {
				t0 := time.Now()
				if t0.After(to) || ctx.Err() != nil {
					break
				}
				err := op(ctx, w)
				t1 := time.Now()
				if t0.After(from) && t1.Before(to) {
					if err != nil {
						errs.Add(1)
					} else {
						ops.Add(1)
						h.Record(t1.Sub(t0))
					}
				}
			}
			mu.Lock()
			total.Merge(&h)
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	r := ClosedResult{Sessions: sessions, Ops: ops.Load(), Errors: errs.Load(), Latency: total.Summary()}
	r.Throughput = float64(r.Ops) / measure.Seconds()
	if n := r.Ops + r.Errors; n > 0 {
		r.ErrorRate = float64(r.Errors) / float64(n)
	}
	return r
}

// OpenResult is an open-loop run's outcome.
type OpenResult struct {
	TargetRate    float64 `json:"target_per_s"`
	ScheduledRate float64 `json:"scheduled_per_s"` // what the Poisson draw actually asked for
	AchievedRate  float64 `json:"achieved_per_s"`  // completions inside the window
	Valid         bool    `json:"valid"`           // achieved within 1% of scheduled: the server kept up
	Ops           uint64  `json:"ops"`
	Errors        uint64  `json:"errors"`
	Latency       Summary `json:"latency"` // from the scheduled arrival time
	// ByClass splits Latency by the class an operation named with SetClass
	// (W2: "read" and "write"). Empty when no operation named one.
	ByClass map[string]Summary `json:"by_class,omitempty"`
}

type classKey struct{}

// SetClass names the class of the operation running under ctx, so OpenLoop
// can report its latency separately. A no-op outside OpenLoop.
func SetClass(ctx context.Context, class string) {
	if p, ok := ctx.Value(classKey{}).(*string); ok {
		*p = class
	}
}

// OpenLoop sends requests as a seeded Poisson process at rate per second,
// whatever the server does, and measures each one's latency from its
// scheduled arrival time, not from when a worker got to send it. If the
// server stalls, arrivals queue up and the queueing shows in the latency:
// no coordinated omission (EVAL 5.4). workers bounds the requests in
// flight (one session each); arrivals beyond it wait in the queue.
func OpenLoop(ctx context.Context, rate float64, workers int, warmup, measure time.Duration, seed uint64, op Op) OpenResult {
	rng := rand.New(rand.NewPCG(seed, 99))
	start := time.Now()
	from, to := start.Add(warmup), start.Add(warmup+measure)
	arrivals := make(chan time.Time, 1<<20)
	var scheduled atomic.Uint64
	go func() { // the schedule: exponential gaps, sent when due
		defer close(arrivals)
		t := start
		for {
			t = t.Add(time.Duration(rng.ExpFloat64() / rate * float64(time.Second)))
			if t.After(to) || ctx.Err() != nil {
				return
			}
			if d := time.Until(t); d > 0 {
				time.Sleep(d)
			}
			if t.After(from) {
				scheduled.Add(1)
			}
			arrivals <- t
		}
	}()
	var mu sync.Mutex
	var total Hist
	classes := map[string]*Hist{}
	var ops, errs, inWindow atomic.Uint64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			var h Hist
			mine := map[string]*Hist{}
			var class string
			cctx := context.WithValue(ctx, classKey{}, &class)
			for due := range arrivals {
				class = ""
				err := op(cctx, w)
				done := time.Now()
				if due.Before(from) {
					continue
				}
				if !done.After(to) {
					inWindow.Add(1)
				}
				if err != nil {
					errs.Add(1)
					continue
				}
				ops.Add(1)
				h.Record(done.Sub(due))
				if class != "" {
					if mine[class] == nil {
						mine[class] = &Hist{}
					}
					mine[class].Record(done.Sub(due))
				}
			}
			mu.Lock()
			total.Merge(&h)
			for c, ch := range mine {
				if classes[c] == nil {
					classes[c] = &Hist{}
				}
				classes[c].Merge(ch)
			}
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	r := OpenResult{TargetRate: rate, Ops: ops.Load(), Errors: errs.Load(), Latency: total.Summary()}
	if len(classes) > 0 {
		r.ByClass = map[string]Summary{}
		for c, ch := range classes {
			r.ByClass[c] = ch.Summary()
		}
	}
	r.AchievedRate = float64(inWindow.Load()) / measure.Seconds()
	r.ScheduledRate = float64(scheduled.Load()) / measure.Seconds()
	// Requests due in the last moments finish just after the window, so
	// allow 1% short of what was scheduled.
	r.Valid = r.AchievedRate >= 0.99*r.ScheduledRate
	return r
}
