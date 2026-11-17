package sim

import (
	"math/rand/v2"
	"time"

	"github.com/jsm05/quorum/internal/vfs"
)

// Process is the code running on one simulated server. The same interface
// is implemented by the toy stores now and by the Quorum node driver later.
//
// A process is single-threaded by construction: Start, Receive and every
// timer callback are called one at a time by the simulator.
type Process interface {
	// Start is called when the node boots, and again after every restart
	// with a brand new Process value: memory does not survive a crash, only
	// what is on Env.FS() does.
	Start(env Env)
	// Receive is called for every message that arrives.
	Receive(from NodeID, payload any)
}

// LeaderReporter is implemented by processes that know whether they lead.
// The nemesis uses it to aim fault F5 (isolate the leader).
type LeaderReporter interface {
	IsLeader() bool
}

// Env is everything a process may use to touch the outside world. There is
// deliberately no way to read the wall clock, start a goroutine or open a
// real socket through it.
type Env interface {
	ID() NodeID
	Servers() []NodeID
	Now() time.Duration
	Send(to NodeID, payload any)
	// After runs fn after d, as measured by this node's clock (which may
	// drift, fault F12). A crash cancels every pending timer.
	After(d time.Duration, fn func())
	FS() vfs.FS
	Rand() *rand.Rand
	Logf(format string, args ...any)
}

// Host runs the servers: it boots processes, routes their messages and
// timers, and carries out crashes, restarts, pauses and clock drift.
type Host struct {
	w          *World
	net        *Network
	nodes      []*slot
	clients    []*Client
	newProcess func(id NodeID) Process

	// OnClientMessage, if set, receives every message addressed to a client
	// id, for harnesses that bring their own clients.
	OnClientMessage func(to NodeID, payload any)
}

// slot is one server: its current process, its disk and its fault state.
type slot struct {
	id      NodeID
	proc    Process
	fs      *vfs.CrashFS
	rng     *rand.Rand
	up      bool
	paused  bool
	gen     int     // bumped on every crash and boot; stale timers and messages check it
	drift   float64 // timer durations are multiplied by this (1 = accurate clock)
	backlog []func()
}

// NewHost creates n servers and the network between them. Call Start to
// boot them.
func NewHost(w *World, n int, base LinkFaults, newProcess func(id NodeID) Process) *Host {
	h := &Host{w: w, newProcess: newProcess}
	h.net = NewNetwork(w, n, base, h.deliver)
	for i := 0; i < n; i++ {
		id := NodeID(i)
		s := &slot{
			id:    id,
			fs:    vfs.NewCrashFS(w.Rand(DiskStream(id))),
			rng:   w.Rand(NodeStream(id)),
			drift: 1,
		}
		s.fs.OnCrash(func() { h.down(s) }) // an armed crash point kills the node
		h.nodes = append(h.nodes, s)
	}
	return h
}

// Network returns the network, for the nemesis.
func (h *Host) Network() *Network { return h.net }

// Servers returns the server ids.
func (h *Host) Servers() []NodeID {
	ids := make([]NodeID, len(h.nodes))
	for i := range ids {
		ids[i] = NodeID(i)
	}
	return ids
}

// Start boots every server.
func (h *Host) Start() {
	for _, s := range h.nodes {
		h.boot(s)
	}
}

func (h *Host) boot(s *slot) {
	s.gen++
	s.up = true
	s.paused = false
	s.proc = h.newProcess(s.id)
	s.proc.Start(&nodeEnv{h: h, s: s, gen: s.gen})
}

// down marks a node dead. Its pending timers and backlog are discarded.
func (h *Host) down(s *slot) {
	if !s.up {
		return
	}
	s.up = false
	s.paused = false
	s.backlog = nil
	s.gen++
	h.w.Logf("node %d crashed", s.id)
}

// Up reports whether a server is running.
func (h *Host) Up(id NodeID) bool { return h.nodes[id].up }

// Paused reports whether a server is paused.
func (h *Host) Paused(id NodeID) bool { return h.nodes[id].paused }

// Drift returns a server's clock rate.
func (h *Host) Drift(id NodeID) float64 { return h.nodes[id].drift }

// FS returns a server's disk, for tests and the nemesis.
func (h *Host) FS(id NodeID) *vfs.CrashFS { return h.nodes[id].fs }

// Process returns the current process on a server (nil while down).
func (h *Host) Process(id NodeID) Process {
	s := h.nodes[id]
	if !s.up {
		return nil
	}
	return s.proc
}

// Crash kills a server now. Its disk keeps only what was durable.
func (h *Host) Crash(id NodeID) {
	s := h.nodes[id]
	h.down(s)
	s.fs.Crash()
}

// Restart boots a crashed server with a fresh process on its surviving disk.
func (h *Host) Restart(id NodeID, opts vfs.RestartOptions) vfs.CrashReport {
	s := h.nodes[id]
	if s.up {
		return vfs.CrashReport{}
	}
	rep := s.fs.Restart(opts)
	h.w.Logf("node %d restarted: %+v", id, rep)
	h.boot(s)
	return rep
}

// Pause freezes a server: messages and timers for it wait until Resume.
func (h *Host) Pause(id NodeID) {
	if s := h.nodes[id]; s.up {
		s.paused = true
	}
}

// Resume unfreezes a server. Everything that arrived while it was paused is
// handled now, in order, so it acts on a stale view of the world first.
func (h *Host) Resume(id NodeID) {
	s := h.nodes[id]
	if !s.paused {
		return
	}
	s.paused = false
	backlog := s.backlog
	s.backlog = nil
	for i, fn := range backlog {
		h.w.After(0, "backlog", int(id), i, fn)
	}
}

// SetDrift sets how fast a server's clock runs (1 = accurate).
func (h *Host) SetDrift(id NodeID, rate float64) { h.nodes[id].drift = rate }

// onNode runs fn on a server if it is still the same incarnation (gen) and
// running. While paused, fn waits in the backlog.
func (h *Host) onNode(s *slot, gen int, fn func()) {
	if !s.up || s.gen != gen {
		return
	}
	if s.paused {
		s.backlog = append(s.backlog, func() { h.onNode(s, gen, fn) })
		return
	}
	fn()
}

// deliver is called by the network for every message that arrives.
func (h *Host) deliver(from, to NodeID, payload any) {
	if to >= ClientBase {
		if h.OnClientMessage != nil {
			h.OnClientMessage(to, payload)
			return
		}
		if i := int(to - ClientBase); i < len(h.clients) {
			h.clients[i].receive(from, payload)
		}
		return
	}
	s := h.nodes[to]
	// Messages are addressed to a node, not to one incarnation of it, so a
	// message sent before a crash can arrive after the restart.
	h.onNode(s, s.gen, func() { s.proc.Receive(from, payload) })
}

// nodeEnv is the Env given to one incarnation of a process. Once the node
// crashes, gen no longer matches and everything it tries to do is ignored.
type nodeEnv struct {
	h   *Host
	s   *slot
	gen int
}

func (e *nodeEnv) alive() bool { return e.s.up && e.s.gen == e.gen }

func (e *nodeEnv) ID() NodeID         { return e.s.id }
func (e *nodeEnv) Servers() []NodeID  { return e.h.Servers() }
func (e *nodeEnv) Now() time.Duration { return e.h.w.Now() }
func (e *nodeEnv) FS() vfs.FS         { return e.s.fs }
func (e *nodeEnv) Rand() *rand.Rand   { return e.s.rng }
func (e *nodeEnv) Logf(f string, a ...any) {
	if e.alive() {
		e.h.w.Logf("n%d: "+f, append([]any{e.s.id}, a...)...)
	}
}

func (e *nodeEnv) Send(to NodeID, payload any) {
	if e.alive() {
		e.h.net.Send(e.s.id, to, payload)
	}
}

func (e *nodeEnv) After(d time.Duration, fn func()) {
	if !e.alive() {
		return
	}
	scaled := time.Duration(float64(d) * e.s.drift)
	e.h.w.After(scaled, "timer", int(e.s.id), 0, func() { e.h.onNode(e.s, e.gen, fn) })
}
