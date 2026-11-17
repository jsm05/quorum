package sim

import (
	"fmt"
	"slices"
	"time"

	"github.com/jsm05/quorum/internal/vfs"
)

// Fault is one entry in the fault catalog (TEST_SPEC section 3).
type Fault int

const (
	FCrashPoint    Fault = 1  // F1: crash at a random filesystem operation
	FTornCrash     Fault = 2  // F2: crash, and keep part of the unsynced tail
	FCrashNow      Fault = 3  // F3: crash between events, losing unsynced data and directory entries
	FPartition     Fault = 4  // F4: split servers into a majority and a minority
	FIsolateLeader Fault = 5  // F5: cut the leader off from everyone
	FOneWay        Fault = 6  // F6: cut one link in one direction
	FBridge        Fault = 7  // F7: A-B and B-C connected, A-C cut
	FDrop          Fault = 8  // F8: drop up to 20% of messages
	FDelay         Fault = 9  // F9: delay spikes, which also reorder
	FDup           Fault = 10 // F10: duplicate up to 5% of messages
	FPause         Fault = 11 // F11: freeze a node, then let it resume with a stale view
	FClockDrift    Fault = 12 // F12: a node's clock runs up to 20% fast or slow
	numFaults            = 13 // faults are numbered 1..12; index 0 is unused
)

func (f Fault) String() string { return fmt.Sprintf("F%d", int(f)) }

// Profile says which faults the nemesis injects and how often.
type Profile struct {
	Name           string
	Weights        [numFaults]int // relative chance of each fault
	MinGap, MaxGap time.Duration  // time between one fault starting and the next
	MinLen, MaxLen time.Duration  // how long a fault lasts
}

func weights(faults ...Fault) [numFaults]int {
	var w [numFaults]int
	for _, f := range faults {
		w[f] = 1
	}
	return w
}

var (
	crashFaults     = []Fault{FCrashPoint, FTornCrash, FCrashNow}
	partitionFaults = []Fault{FPartition, FIsolateLeader, FOneWay, FBridge}
	linkFaults      = []Fault{FDrop, FDelay, FDup}
	allFaults       = []Fault{FCrashPoint, FTornCrash, FCrashNow, FPartition, FIsolateLeader, FOneWay, FBridge, FDrop, FDelay, FDup, FPause, FClockDrift}
)

// Profiles available so far. snapshot-heavy and headline arrive with the
// milestones that need them.
var Profiles = map[string]Profile{
	"election": {
		Name:    "election",
		Weights: weights(append(append(slices.Clone(crashFaults), partitionFaults...), FPause, FClockDrift)...),
		MinGap:  time.Second, MaxGap: 3 * time.Second,
		MinLen: time.Second, MaxLen: 5 * time.Second,
	},
	"none": {Name: "none"},
	"net": {
		Name:    "net",
		Weights: weights(append(append(slices.Clone(partitionFaults), linkFaults...), FPause, FClockDrift)...),
		MinGap:  time.Second, MaxGap: 3 * time.Second,
		MinLen: time.Second, MaxLen: 5 * time.Second,
	},
	"mixed": {
		Name:    "mixed",
		Weights: weights(allFaults...),
		MinGap:  time.Second, MaxGap: 3 * time.Second,
		MinLen: time.Second, MaxLen: 5 * time.Second,
	},
	"crash-heavy": {
		Name:    "crash-heavy",
		Weights: weights(crashFaults...),
		MinGap:  500 * time.Millisecond, MaxGap: 2 * time.Second,
		MinLen: 500 * time.Millisecond, MaxLen: 3 * time.Second,
	},
	"snapshot-heavy": {
		Name:    "snapshot-heavy",
		Weights: weights(append(append(slices.Clone(crashFaults), partitionFaults...), FDrop, FDup, FPause)...),
		MinGap:  time.Second, MaxGap: 3 * time.Second,
		MinLen: time.Second, MaxLen: 5 * time.Second,
	},
	"partition-heavy": {
		Name:    "partition-heavy",
		Weights: weights(append(slices.Clone(partitionFaults), FPause)...),
		MinGap:  time.Second, MaxGap: 3 * time.Second,
		MinLen: time.Second, MaxLen: 6 * time.Second,
	},
}

// ProfileNames returns the profile names, sorted.
func ProfileNames() []string {
	names := make([]string, 0, len(Profiles))
	for n := range Profiles {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// Nemesis injects faults on a schedule drawn from its own random stream,
// then heals everything at the end of the fault window.
//
// Simplifications, so the schedule stays easy to reason about:
//   - Ending any partition fault heals all links, even if another partition
//     fault started in the meantime.
//   - It may take down more than a minority of nodes at once. Safety must
//     hold anyway; only liveness is allowed to suffer.
type Nemesis struct {
	h       *Host
	w       *World
	rng     *rand64
	p       Profile
	weights [numFaults]int
	end     time.Duration
	over    bool

	Counts         [numFaults]int // faults injected, by number
	LostDirEntries int            // directory entries undone by crashes
	LostBytes      int            // unsynced bytes dropped by crashes
	TornFiles      int            // files left with a torn tail
}

// NewNemesis prepares a nemesis that injects faults until end.
func NewNemesis(h *Host, p Profile, end time.Duration) *Nemesis {
	n := &Nemesis{h: h, w: h.w, rng: &rand64{h.w.Rand(StreamNemesis)}, p: p, end: end}
	servers := len(h.nodes)
	for f := Fault(1); f < numFaults; f++ {
		if n.applicable(f, servers) {
			n.weights[f] = p.Weights[f]
		}
	}
	return n
}

// applicable reports whether a fault means anything with this many servers.
// A partition of one node, for example, does nothing, so it is not counted.
func (n *Nemesis) applicable(f Fault, servers int) bool {
	switch f {
	case FPartition, FIsolateLeader, FOneWay:
		return servers >= 2
	case FBridge:
		return servers >= 3
	}
	return true
}

// Start schedules the first fault and the final heal.
func (n *Nemesis) Start() {
	n.w.At(n.end, "heal-all", 0, 0, n.healAll)
	if n.total() == 0 {
		return
	}
	n.w.After(n.rng.between(n.p.MinGap, n.p.MaxGap), "nemesis", 0, 0, n.next)
}

func (n *Nemesis) total() int {
	t := 0
	for _, w := range n.weights {
		t += w
	}
	return t
}

func (n *Nemesis) next() {
	if n.over {
		return
	}
	f := n.pick()
	n.Counts[f]++
	n.w.Logf("nemesis: %s", f)
	n.inject(f, n.rng.between(n.p.MinLen, n.p.MaxLen))
	n.w.After(n.rng.between(n.p.MinGap, n.p.MaxGap), "nemesis", 0, 0, n.next)
}

func (n *Nemesis) pick() Fault {
	r := n.rng.IntN(n.total())
	for f := Fault(1); f < numFaults; f++ {
		if r < n.weights[f] {
			return f
		}
		r -= n.weights[f]
	}
	panic("sim: nemesis weights do not add up")
}

// later runs fn after d unless the final heal has already happened.
func (n *Nemesis) later(d time.Duration, f Fault, fn func()) {
	n.w.After(d, "nemesis-end", int(f), 0, func() {
		if !n.over {
			fn()
		}
	})
}

func (n *Nemesis) inject(f Fault, length time.Duration) {
	net := n.h.net
	switch f {
	case FCrashPoint, FTornCrash:
		id := n.anyServer()
		// Arm a crash point a few disk operations ahead. If the node does
		// not touch its disk soon enough, crash it anyway.
		n.h.FS(id).CrashAfter(n.rng.IntN(20))
		n.later(n.rng.between(0, 500*time.Millisecond), f, func() { n.h.Crash(id) })
		n.later(500*time.Millisecond+length, f, func() { n.restart(id, f == FTornCrash) })
	case FCrashNow:
		id := n.anyServer()
		n.h.Crash(id)
		n.later(length, f, func() { n.restart(id, false) })
	case FPartition:
		ids := n.shuffled()
		minority := 1 + n.rng.IntN(max(1, (len(ids)-1)/2))
		net.Partition(ids[:minority], ids[minority:])
		n.later(length, f, net.Heal)
	case FIsolateLeader:
		leader := n.leader()
		var rest []NodeID
		for _, id := range n.h.Servers() {
			if id != leader {
				rest = append(rest, id)
			}
		}
		net.Partition([]NodeID{leader}, rest)
		n.later(length, f, net.Heal)
	case FOneWay:
		ids := n.shuffled()
		net.Block(ids[0], ids[1])
		n.later(length, f, net.Heal)
	case FBridge:
		ids := n.shuffled()
		// ids[0] is the bridge. Split the rest into two sides that can only
		// reach each other through it.
		rest := ids[1:]
		k := 1 + n.rng.IntN(len(rest)-1)
		for _, a := range rest[:k] {
			for _, c := range rest[k:] {
				net.Block(a, c)
				net.Block(c, a)
			}
		}
		n.later(length, f, net.Heal)
	case FDrop:
		lf := net.Faults()
		lf.Drop = 0.05 + 0.15*n.rng.Float64()
		net.SetFaults(lf)
		n.later(length, f, func() { lf := net.Faults(); lf.Drop = net.Base().Drop; net.SetFaults(lf) })
	case FDelay:
		lf := net.Faults()
		lf.MaxDelay = n.rng.between(50*time.Millisecond, 500*time.Millisecond)
		net.SetFaults(lf)
		n.later(length, f, func() { lf := net.Faults(); lf.MaxDelay = net.Base().MaxDelay; net.SetFaults(lf) })
	case FDup:
		lf := net.Faults()
		lf.Dup = 0.01 + 0.04*n.rng.Float64()
		net.SetFaults(lf)
		n.later(length, f, func() { lf := net.Faults(); lf.Dup = net.Base().Dup; net.SetFaults(lf) })
	case FPause:
		id := n.anyServer()
		n.h.Pause(id)
		n.later(length, f, func() { n.h.Resume(id) })
	case FClockDrift:
		id := n.anyServer()
		n.h.SetDrift(id, 0.8+0.4*n.rng.Float64())
		n.later(length, f, func() { n.h.SetDrift(id, 1) })
	}
}

func (n *Nemesis) restart(id NodeID, tear bool) {
	if n.h.Up(id) {
		return
	}
	rep := n.h.Restart(id, vfs.RestartOptions{Tear: tear})
	n.LostDirEntries += rep.LostDirEntries
	n.LostBytes += rep.LostBytes
	n.TornFiles += rep.TornFiles
}

// healAll ends the fault window: every link healed, every node running at
// normal speed, every crashed node restarted.
func (n *Nemesis) healAll() {
	n.over = true
	net := n.h.net
	net.Heal()
	net.ResetFaults()
	for _, id := range n.h.Servers() {
		n.h.SetDrift(id, 1)
		n.h.Resume(id)
		n.h.FS(id).Disarm()
		n.restart(id, false)
	}
	n.w.Logf("nemesis: healed everything")
}

// Healed reports whether nothing is broken any more.
func (n *Nemesis) Healed() bool {
	net := n.h.net
	if !net.Healed() || net.Faults() != net.Base() {
		return false
	}
	for _, id := range n.h.Servers() {
		if !n.h.Up(id) || n.h.Paused(id) || n.h.Drift(id) != 1 {
			return false
		}
	}
	return true
}

func (n *Nemesis) anyServer() NodeID { return NodeID(n.rng.IntN(len(n.h.nodes))) }

func (n *Nemesis) shuffled() []NodeID {
	ids := n.h.Servers()
	n.rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
	return ids
}

// leader returns the node that says it leads, or a random node if none does.
func (n *Nemesis) leader() NodeID {
	for _, id := range n.h.Servers() {
		if lr, ok := n.h.Process(id).(LeaderReporter); ok && lr.IsLeader() {
			return id
		}
	}
	return n.anyServer()
}
