package sim

import (
	"slices"
	"testing"
	"time"
)

// TestClock is T2.6: events run in time order, ties in the order they were
// scheduled, and the clock jumps straight to each event's time.
func TestClock(t *testing.T) {
	w := NewWorld(1)
	var got []string
	at := func(d time.Duration, name string) {
		w.At(d, name, 0, 0, func() { got = append(got, name) })
	}
	at(30*time.Millisecond, "c")
	at(10*time.Millisecond, "a1")
	at(20*time.Millisecond, "b")
	at(10*time.Millisecond, "a2") // same time as a1, scheduled later
	at(10*time.Millisecond, "a3")

	w.RunUntil(25 * time.Millisecond)
	if want := []string{"a1", "a2", "a3", "b"}; !slices.Equal(got, want) {
		t.Fatalf("ran %v, want %v", got, want)
	}
	if w.Now() != 25*time.Millisecond {
		t.Fatalf("Now = %s, want 25ms", w.Now())
	}

	// After is relative to now, and an event can schedule another.
	w.After(time.Millisecond, "d", 0, 0, func() {
		got = append(got, "d")
		w.After(0, "e", 0, 0, func() { got = append(got, "e") })
	})
	for w.Step() {
	}
	if want := []string{"a1", "a2", "a3", "b", "d", "e", "c"}; !slices.Equal(got, want) {
		t.Fatalf("ran %v, want %v", got, want)
	}
	if w.Now() != 30*time.Millisecond {
		t.Fatalf("Now = %s, want 30ms", w.Now())
	}
	if w.Events() != 7 {
		t.Fatalf("Events = %d, want 7", w.Events())
	}
}

func TestEventInThePastPanics(t *testing.T) {
	w := NewWorld(1)
	w.At(10*time.Millisecond, "x", 0, 0, func() {})
	w.Step()
	defer func() {
		if recover() == nil {
			t.Fatal("scheduling an event in the past did not panic")
		}
	}()
	w.At(5*time.Millisecond, "past", 0, 0, func() {})
}

// TestHash: the trace hash depends on what ran and when, not on tracing.
func TestHash(t *testing.T) {
	run := func(kind string, delay time.Duration, trace bool) uint64 {
		w := NewWorld(1)
		if trace {
			w.SetTrace(&discard{})
		}
		w.After(delay, kind, 1, 2, func() { w.Logf("hello %d", 1) })
		w.After(5*time.Millisecond, "other", 3, 4, func() {})
		for w.Step() {
		}
		return w.Hash()
	}
	base := run("deliver", time.Millisecond, false)
	if run("deliver", time.Millisecond, true) != base {
		t.Fatal("turning tracing on changed the hash")
	}
	if run("timer", time.Millisecond, false) == base {
		t.Fatal("a different event kind gave the same hash")
	}
	if run("deliver", 2*time.Millisecond, false) == base {
		t.Fatal("a different event time gave the same hash")
	}
}

type discard struct{ n int }

func (d *discard) Write(p []byte) (int, error) { d.n += len(p); return len(p), nil }

// TestStreams: each stream is repeatable, and streams are independent.
func TestStreams(t *testing.T) {
	draw := func(seed uint64, s Stream) []uint64 {
		r := NewWorld(seed).Rand(s)
		out := make([]uint64, 5)
		for i := range out {
			out[i] = r.Uint64()
		}
		return out
	}
	if !slices.Equal(draw(7, StreamNetwork), draw(7, StreamNetwork)) {
		t.Fatal("same seed and stream gave different numbers")
	}
	if slices.Equal(draw(7, StreamNetwork), draw(7, StreamNemesis)) {
		t.Fatal("two streams gave the same numbers")
	}
	if slices.Equal(draw(7, StreamNetwork), draw(8, StreamNetwork)) {
		t.Fatal("two seeds gave the same numbers")
	}
}

// TestEventThroughput is T2.10: the simulator runs at least 200,000 events
// per second. A ping-pong between two nodes over the network is a fair
// stand-in for real work: every event is a delivery with random delay.
func TestEventThroughput(t *testing.T) {
	if raceEnabled || testing.Short() {
		t.Skip("speed test: skipped under -race and -short")
	}
	w := NewWorld(1)
	var net *Network
	const total = 500_000
	net = NewNetwork(w, 2, LinkFaults{MinDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond},
		func(from, to NodeID, payload any) {
			if w.Events() < total {
				net.Send(to, from, payload)
			}
		})
	for i := 0; i < 16; i++ {
		net.Send(0, 1, i)
	}
	start := time.Now()
	for w.Step() {
	}
	elapsed := time.Since(start)
	rate := float64(w.Events()) / elapsed.Seconds()
	t.Logf("%d events in %s: %.0f events/s", w.Events(), elapsed.Round(time.Millisecond), rate)
	if rate < 200_000 {
		t.Fatalf("%.0f events/s, want at least 200,000", rate)
	}
}
