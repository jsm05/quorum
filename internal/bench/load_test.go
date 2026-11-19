package bench

import (
	"context"
	"testing"
	"time"
)

// The open-loop generator reports queueing delay; the closed-loop one
// hides it (coordinated omission). A fake operation takes 1 ms, except
// that the "server" stalls completely for 1 s in the middle.
func TestOpenLoopSeesStall(t *testing.T) {
	newOp := func(start time.Time) Op {
		stallFrom, stallTo := start.Add(1500*time.Millisecond), start.Add(2500*time.Millisecond)
		return func(ctx context.Context, w int) error {
			now := time.Now()
			if now.After(stallFrom) && now.Before(stallTo) {
				time.Sleep(time.Until(stallTo))
			}
			time.Sleep(time.Millisecond)
			return nil
		}
	}
	open := OpenLoop(context.Background(), 1000, 64, 500*time.Millisecond, 3*time.Second, 1, newOp(time.Now()))
	closed := ClosedLoop(context.Background(), 8, 500*time.Millisecond, 3*time.Second, newOp(time.Now()))
	t.Logf("open loop: %+v", open.Latency)
	t.Logf("closed loop: %+v", closed.Latency)
	// About a third of the open-loop requests arrive during or just after
	// the stall and wait for it: p99 is hundreds of milliseconds.
	if open.Latency.P99 < 400 {
		t.Fatalf("open loop p99 %.1f ms: the stall did not show", open.Latency.P99)
	}
	// Closed loop: only the 8 requests in flight saw it; p99 looks fine.
	if closed.Latency.P99 > 50 {
		t.Fatalf("closed loop p99 %.1f ms: expected it to hide the stall", closed.Latency.P99)
	}
	if closed.Latency.Max < 900 {
		t.Fatalf("closed loop max %.1f ms: the stall should still be in the max", closed.Latency.Max)
	}
}

// At a rate the server can sustain, the open loop achieves it (valid).
func TestOpenLoopAchievesRate(t *testing.T) {
	op := func(ctx context.Context, w int) error { time.Sleep(2 * time.Millisecond); return nil }
	r := OpenLoop(context.Background(), 500, 32, 200*time.Millisecond, 2*time.Second, 2, op)
	if !r.Valid {
		t.Fatalf("achieved %.1f of %.1f scheduled per second", r.AchievedRate, r.ScheduledRate)
	}
	if r.Latency.P50 < 2 || r.Latency.P50 > 10 {
		t.Fatalf("p50 %.2f ms for a 2 ms operation", r.Latency.P50)
	}
}

func TestOpenLoopByClass(t *testing.T) {
	op := func(ctx context.Context, w int) error {
		if w%2 == 0 {
			SetClass(ctx, "read")
			time.Sleep(time.Millisecond)
		} else {
			SetClass(ctx, "write")
			time.Sleep(20 * time.Millisecond)
		}
		return nil
	}
	r := OpenLoop(context.Background(), 200, 2, 0, time.Second, 1, op)
	rd, wr := r.ByClass["read"], r.ByClass["write"]
	if rd.Count == 0 || wr.Count == 0 || rd.Count+wr.Count != r.Latency.Count {
		t.Fatalf("classes %+v, total %d", r.ByClass, r.Latency.Count)
	}
	if rd.P50 >= wr.P50 {
		t.Fatalf("read p50 %v not below write p50 %v", rd.P50, wr.P50)
	}
}
