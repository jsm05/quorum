package sim

import (
	"container/heap"
	"fmt"
	"io"
	"math/rand/v2"
	"time"
)

// Stream names an independent source of randomness inside a run.
//
// Each part of the simulation draws from its own stream. That way adding a
// client, say, does not shift the random numbers the network sees, and a
// change in one place does not reshuffle the whole run.
type Stream uint64

const (
	StreamNetwork  Stream = 1
	StreamNemesis  Stream = 2
	StreamClients  Stream = 3
	StreamWorkload Stream = 4
	streamNodeBase Stream = 1000
	streamDiskBase Stream = 2000
)

// NodeStream is the randomness given to node id's own code.
func NodeStream(id NodeID) Stream { return streamNodeBase + Stream(id) }

// DiskStream is the randomness used by node id's CrashFS.
func DiskStream(id NodeID) Stream { return streamDiskBase + Stream(id) }

// World is the virtual clock and the queue of events.
//
// Nothing happens in a simulation except by an event running. Running an
// event moves the clock to that event's time; nothing happens in between, so
// a 60-second run takes as long as its events take to run, not 60 seconds.
type World struct {
	seed   uint64
	now    time.Duration
	seq    uint64 // tie-breaker: events at the same time run in the order scheduled
	queue  eventQueue
	events uint64 // events run so far
	hash   uint64 // running FNV-1a hash of every event run
	trace  io.Writer
	after  func() // called after every event (invariant checks)
	halted bool
}

// event is one thing scheduled to happen. kind, a and b describe it for the
// trace hash (for example "deliver", from, to).
type event struct {
	at   time.Duration
	seq  uint64
	kind string
	a, b int
	fn   func()
}

// NewWorld returns a world at time 0 for the given seed.
func NewWorld(seed uint64) *World {
	return &World{seed: seed, hash: fnvOffset}
}

// Seed returns the seed this world was made with.
func (w *World) Seed() uint64 { return w.seed }

// Now returns the virtual time.
func (w *World) Now() time.Duration { return w.now }

// Rand returns a new generator for stream s. Two calls with the same stream
// return two generators that produce the same numbers, so call it once per
// stream and keep the result.
func (w *World) Rand(s Stream) *rand.Rand {
	return rand.New(rand.NewPCG(w.seed, uint64(s)))
}

// At schedules fn to run at virtual time at.
func (w *World) At(at time.Duration, kind string, a, b int, fn func()) {
	if at < w.now {
		panic(fmt.Sprintf("sim: event %q scheduled at %s, before now (%s)", kind, at, w.now))
	}
	w.seq++
	heap.Push(&w.queue, &event{at: at, seq: w.seq, kind: kind, a: a, b: b, fn: fn})
}

// After schedules fn to run d after now.
func (w *World) After(d time.Duration, kind string, a, b int, fn func()) {
	w.At(w.now+d, kind, a, b, fn)
}

// Step runs the next event. It returns false when there is nothing left.
func (w *World) Step() bool {
	if len(w.queue) == 0 {
		return false
	}
	ev := heap.Pop(&w.queue).(*event)
	w.now = ev.at
	w.events++
	w.mix(ev)
	ev.fn()
	if w.after != nil {
		w.after()
	}
	return true
}

// SetAfterEvent sets a function to call after every event. Invariant checks
// hook in here. It must not schedule events or draw random numbers, or the
// run would change just because it is being checked.
func (w *World) SetAfterEvent(fn func()) { w.after = fn }

// Halt makes RunUntil stop after the current event. The harness calls it
// once an invariant fails, since nothing after that point matters.
func (w *World) Halt() { w.halted = true }

// Halted reports whether Halt was called.
func (w *World) Halted() bool { return w.halted }

// RunUntil runs every event up to and including time t, then sets the clock
// to t.
func (w *World) RunUntil(t time.Duration) {
	for len(w.queue) > 0 && w.queue[0].at <= t && !w.halted {
		w.Step()
	}
	if t > w.now && !w.halted {
		w.now = t
	}
}

// Pending returns the number of events waiting to run.
func (w *World) Pending() int { return len(w.queue) }

// Events returns how many events have run.
func (w *World) Events() uint64 { return w.events }

// Hash returns a fingerprint of every event run so far: its time, kind and
// the two numbers that describe it. Two runs with equal hashes ran the same
// events at the same times.
func (w *World) Hash() uint64 { return w.hash }

// SetTrace sends a line per event, plus anything passed to Logf, to out.
// Tracing does not change the hash.
func (w *World) SetTrace(out io.Writer) { w.trace = out }

// Logf writes a line to the trace, if tracing is on.
func (w *World) Logf(format string, args ...any) {
	if w.trace == nil {
		return
	}
	fmt.Fprintf(w.trace, "%12s  %s\n", w.now, fmt.Sprintf(format, args...))
}

// FNV-1a, 64-bit. Written out by hand so hashing an event allocates nothing.
const (
	fnvOffset = 14695981039346656037
	fnvPrime  = 1099511628211
)

func (w *World) mix(ev *event) {
	h := w.hash
	for _, v := range [3]uint64{uint64(ev.at), uint64(ev.a), uint64(ev.b)} {
		for i := 0; i < 8; i++ {
			h ^= v & 0xff
			h *= fnvPrime
			v >>= 8
		}
	}
	for i := 0; i < len(ev.kind); i++ {
		h ^= uint64(ev.kind[i])
		h *= fnvPrime
	}
	w.hash = h
	if w.trace != nil {
		fmt.Fprintf(w.trace, "%12s  %s %d %d\n", ev.at, ev.kind, ev.a, ev.b)
	}
}

// eventQueue is a min-heap ordered by (time, sequence number). It implements
// container/heap's interface.
type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() any {
	old := *q
	ev := old[len(old)-1]
	old[len(old)-1] = nil // let the garbage collector free the event
	*q = old[:len(old)-1]
	return ev
}
